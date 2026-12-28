// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.gate;

import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.startcheck.StartCheck;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.determinism.V3Genesis.BRIDGE_SESSION;
import static com.openexchange.core.determinism.V3Genesis.FORWARDER_SESSION;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The global gate closes when no forwarder or no bridge has been registered for five seconds of log time, and opens in the
 * entry that completes the pair. The rig runs at microseconds; every sweep is a log entry.
 */
public class NoMatchingTest {

    private static final long N = 5_000_000L;

    private static V3Rig running() {
        final V3Rig r = V3Rig.open();
        r.twoParty();
        r.now += 1_000_000;
        return r;
    }

    private static void close(final V3Rig r, final long session) {
        r.engine.onSessionClose(session, r.now);
    }

    private static void register(final V3Rig r, final long session, final SessionClass cls) {
        r.openSession(session, cls);
        assertEquals(AdminResult.ACCEPTED, r.engine.applyRegisterSession(session, 8_000, cls, 0, true, 0, session, 0L, r.now).result());
    }

    private static void sweepAt(final V3Rig r, final long time) {
        r.now = time;
        r.engine.sweep(time);
    }

    private static boolean closed(final V3Rig r) {
        return r.globalHas(GateReason.NO_MATCHING);
    }

    private static CoreRejectReason refusedCreate(final V3Rig r) {
        r.mark();
        r.engine.orders().applyCreate(r.limit(1, 0, 90 * ONE, ONE), r.now);
        return r.first(CoreEngineEvent.OrderReject.class).reason();
    }

    private static CoreEngineEvent.AdminAck gate(final V3Rig r, final GateState state, final GateReason reason) {
        r.mark();
        r.engine.applyOrderEntryGate(7_300, OrderEntryGate.GLOBAL, state, reason, r.now);
        return r.onlyAck();
    }

    private static void assertRefused(final V3Rig r, final CoreRejectReason reason) {
        final int before = r.globalReasons();
        final CoreEngineEvent.AdminAck a = gate(r, GateState.OPEN, GateReason.ADMIN);
        assertEquals(AdminResult.REJECTED, a.result());
        assertEquals(reason.code(), a.reason());
        assertEquals("it clears nothing", before, r.globalReasons());
    }

    private static byte[] image(final V3Rig r) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final byte[] out = new byte[BalanceSnapshotCodec.serialize(r.engine, b, 0)];
        b.getBytes(0, out);
        return out;
    }

    private static List<String> deadlines(final V3Rig r) {
        final List<String> out = new ArrayList<>();
        r.engine.deadlines().forEach((at, id, kind) -> out.add(at + ":" + id + ":" + kind));
        return out;
    }

    // ---------------------------------------------------------------- closing and opening

    @Test
    public void eitherOneMissingClosesTheGateAtTheDeadlineAndTheNextOneOpensIt() {
        for (final boolean forwarder : new boolean[] {true, false}) {
            final SessionClass cls = forwarder ? SessionClass.FORWARDER : SessionClass.BRIDGE;
            final V3Rig r = running();
            assertEquals(0L, r.engine.noMatchingSince());
            close(r, forwarder ? FORWARDER_SESSION : BRIDGE_SESSION);
            final long since = r.now;
            assertEquals(cls + ": the log time of the close", since, r.engine.noMatchingSince());

            r.mark();
            sweepAt(r, since + N - 1);
            assertFalse(cls + ": a microsecond before", closed(r));
            r.create(r.limit(1, 0, 90 * ONE, ONE));
            sweepAt(r, since + N);
            assertTrue(cls + ": at the deadline", closed(r));
            assertEquals(1, r.count(CoreEngineEvent.AdmissionState.class));
            assertEquals(CoreRejectReason.NO_MATCHING, refusedCreate(r));
            r.mark();
            r.amend(1, 1, 0, 3 * ONE);
            assertEquals(CoreRejectReason.NO_MATCHING, r.first(CoreEngineEvent.OrderReject.class).reason());

            r.now += 60_000_000;
            register(r, 51, cls);
            assertFalse(closed(r));
            assertEquals(0, r.globalReasons());
            assertEquals(0L, r.engine.noMatchingSince());
            r.create(r.limit(1, 0, 90 * ONE, ONE));
        }
    }

    @Test
    public void theTimeRunsFromTheFirstOfTheTwo() {
        final V3Rig r = running();
        close(r, BRIDGE_SESSION);
        final long since = r.now;
        r.now += 3_000_000;
        close(r, FORWARDER_SESSION);
        assertEquals(since, r.engine.noMatchingSince());
        register(r, 51, SessionClass.BRIDGE); // the first is back, the pair never was
        assertEquals(since, r.engine.noMatchingSince());
        sweepAt(r, since + N);
        assertTrue(closed(r));
        register(r, 52, SessionClass.FORWARDER);
        assertFalse(closed(r));
    }

    @Test
    public void whatTheRestartOfOneCopyDoesNotTrip() {
        final V3Rig r = running();
        register(r, 51, SessionClass.FORWARDER);
        close(r, FORWARDER_SESSION); // one of two
        assertEquals(0L, r.engine.noMatchingSince());
        sweepAt(r, r.now + 100 * N);
        assertFalse(closed(r));

        close(r, 51);
        r.now += N - 1;
        register(r, 52, SessionClass.FORWARDER); // the only one, back in time
        sweepAt(r, r.now + 100 * N);
        assertFalse(closed(r));
        assertEquals("and it leaves no deadline", List.of(), deadlines(r).stream()
                .filter(d -> d.endsWith(":" + DeadlineIndex.KIND_NO_MATCHING)).toList());
    }

    @Test
    public void aSessionThatIsOnlyOpenOrOfAnotherClassDoesNotCount() {
        final V3Rig r = running();
        close(r, BRIDGE_SESSION);
        r.openSession(51, SessionClass.BRIDGE); // not registered
        register(r, 52, SessionClass.GATEWAY);
        sweepAt(r, r.now + N);
        assertTrue(closed(r));
        assertEquals(AdminResult.REJECTED, r.engine.applyRegisterSession(51, 1, SessionClass.BRIDGE, 0, false, 0, 51, 0L, r.now).result());
        assertTrue("a refused registration opens nothing", closed(r));
    }

    @Test
    public void aLeaderChangeTouchesNeitherTheTimeNorTheGate() {
        final V3Rig r = running();
        assertTrue(r.engine.onLeadershipTerm(1, 4_096, r.now, TestBuilds.appVersion(0)));
        r.engine.onOwnStartCheckPassed(1, r.now);
        sweepAt(r, r.now + 100 * N);
        assertEquals(0L, r.engine.noMatchingSince());
        assertEquals(0, r.globalReasons());
    }

    // ---------------------------------------------------------------- the genesis and the bind

    @Test
    public void theTimeOfANewInstallationRunsFromTheGenesis() {
        final V3Rig r = V3Rig.preGenesis();
        r.now += 1_000;
        r.engine.applyCoreConfig(V3Genesis.config(V3Genesis.GENESIS_CONFIG_VERSION, 5), r.now);
        final long genesis = r.now;
        assertEquals(genesis, r.engine.noMatchingSince());
        sweepAt(r, genesis + N - 1);
        assertFalse(closed(r));
        sweepAt(r, genesis + N);
        assertEquals(1 << GateReason.GENESIS.code() | 1 << GateReason.NO_MATCHING.code(), r.globalReasons());
        assertRefused(r, CoreRejectReason.LIMITS_MISSING);
        V3Genesis.boundRequests(r.engine, V3Genesis.REMEMBERED);
        assertRefused(r, CoreRejectReason.ME_LANE_INACTIVE);
        assertTrue(r.bindFresh());
        assertRefused(r, CoreRejectReason.NO_MATCHING);

        register(r, 51, SessionClass.FORWARDER);
        assertTrue(closed(r));
        register(r, 52, SessionClass.BRIDGE);
        assertEquals("the first opening is the operator's", 1 << GateReason.GENESIS.code(), r.globalReasons());
        assertEquals(CoreRejectReason.GATE_CLOSED, refusedCreate(r));
        assertEquals(AdminResult.ACCEPTED, gate(r, GateState.OPEN, GateReason.ADMIN).result());
        assertEquals(0, r.globalReasons());
    }

    @Test
    public void theBindThatRevokesTheOnlyForwarderStartsTheTime() {
        final V3Rig r = V3Rig.preGenesis();
        r.openSession(51, SessionClass.FORWARDER);
        r.engine.applyRegisterSession(51, 1, SessionClass.FORWARDER, 0, true, 0, 51, V3Rig.EPOCH + 1, r.now);
        r.openSession(52, SessionClass.BRIDGE);
        r.engine.applyRegisterSession(52, 1, SessionClass.BRIDGE, 0, true, 0, 52, V3Rig.EPOCH, r.now);
        assertEquals("nothing before the genesis", 0L, r.engine.noMatchingSince());
        r.engine.applyCoreConfig(V3Genesis.config(V3Genesis.GENESIS_CONFIG_VERSION, 5), r.now);
        assertEquals("both were there at the genesis", 0L, r.engine.noMatchingSince());
        r.now += 1_000;
        assertTrue(r.bindFresh());
        assertEquals(r.now, r.engine.noMatchingSince());
        sweepAt(r, r.now + N);
        assertTrue(closed(r));
    }

    // ---------------------------------------------------------------- with the other reasons

    @Test
    public void anOperatorCannotSetOrClearIt() {
        final V3Rig r = running();
        assertEquals(CoreRejectReason.INVALID.code(), gate(r, GateState.SUSPENDED, GateReason.NO_MATCHING).reason());
        assertFalse(closed(r));
        close(r, BRIDGE_SESSION);
        sweepAt(r, r.now + N);
        assertRefused(r, CoreRejectReason.NO_MATCHING);
        r.mark();
        r.engine.applyOrderEntryGate(1, OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.NO_MATCHING, r.now);
        assertEquals("named or not", CoreRejectReason.NO_MATCHING.code(), r.onlyAck().reason());
        r.mark();
        r.engine.applyOrderEntryGate(1, 1, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        assertEquals("a market halted itself is no matter of trying again", CoreRejectReason.GATE_CLOSED, refusedCreate(r));
        r.engine.applyOrderEntryGate(1, 1, GateState.OPEN, GateReason.ADMIN, r.now);
        assertEquals("a market's own gate still opens", 0, r.engine.gate().reasons(1));
        assertEquals(CoreRejectReason.NO_MATCHING, refusedCreate(r));
    }

    @Test
    public void anOperatorsHaltStaysAndIsAnsweredAsAHalt() {
        for (final boolean haltFirst : new boolean[] {true, false}) {
            final V3Rig r = running();
            if (haltFirst) {
                gate(r, GateState.SUSPENDED, GateReason.ADMIN);
            }
            close(r, BRIDGE_SESSION);
            sweepAt(r, r.now + N);
            if (!haltFirst) {
                gate(r, GateState.SUSPENDED, GateReason.ADMIN);
            }
            assertEquals(CoreRejectReason.GATE_CLOSED, refusedCreate(r));
            assertRefused(r, CoreRejectReason.NO_MATCHING);
            register(r, 51, SessionClass.BRIDGE);
            assertEquals(1 << GateReason.ADMIN.code(), r.globalReasons());
            assertEquals(CoreRejectReason.GATE_CLOSED, refusedCreate(r));
            assertEquals(AdminResult.ACCEPTED, gate(r, GateState.OPEN, GateReason.ADMIN).result());
        }
    }

    @Test
    public void aHaltedFeedIsAnsweredFirst() {
        for (final boolean haltFirst : new boolean[] {true, false}) {
            final V3Rig r = running();
            if (haltFirst) {
                halt(r);
            }
            close(r, FORWARDER_SESSION);
            sweepAt(r, r.now + N);
            if (!haltFirst) {
                halt(r);
            }
            assertTrue(closed(r) && r.globalHas(GateReason.BRIDGE_HALT));
            assertEquals(CoreRejectReason.GATE_CLOSED, refusedCreate(r));
            assertRefused(r, CoreRejectReason.FEED_HALTED);
            register(r, 51, SessionClass.FORWARDER);
            assertEquals(1 << GateReason.BRIDGE_HALT.code(), r.globalReasons());
        }
    }

    private static void halt(final V3Rig r) {
        r.engine.applyFeedHalt(BRIDGE_SESSION, 1L, FeedHaltReason.SOURCE_SCHEMA, V3Rig.EPOCH, r.cursor() + 1, r.cursor() + 1, 7L, r.now);
        assertTrue(r.globalHas(GateReason.BRIDGE_HALT));
    }

    @Test
    public void aStartCheckIsAnsweredFirstAndEndsOnItsOwn() {
        for (final boolean checkFirst : new boolean[] {true, false}) {
            final V3Rig r = running();
            if (checkFirst) {
                r.engine.onLeadershipTerm(1, 4_096, r.now, TestBuilds.appVersion(0));
            }
            close(r, FORWARDER_SESSION);
            sweepAt(r, r.now + N);
            if (!checkFirst) {
                r.engine.onLeadershipTerm(1, 4_096, r.now, TestBuilds.appVersion(0));
            }
            assertTrue(closed(r) && r.globalHas(GateReason.START_CHECK));
            assertEquals(CoreRejectReason.START_CHECK, refusedCreate(r));
            assertRefused(r, CoreRejectReason.START_CHECK);
            if (checkFirst) { // the check ends first, then the pair is complete; or the other way round
                pass(r);
                assertEquals(1 << GateReason.NO_MATCHING.code(), r.globalReasons());
                assertEquals(CoreRejectReason.NO_MATCHING, refusedCreate(r));
                register(r, 51, SessionClass.FORWARDER);
            } else {
                register(r, 51, SessionClass.FORWARDER);
                assertEquals(1 << GateReason.START_CHECK.code(), r.globalReasons());
                pass(r);
            }
            assertEquals(0, r.globalReasons());
        }
    }

    private static void pass(final V3Rig r) {
        final StartCheck c = r.engine.startCheck();
        for (final int part : new int[] {StartCheck.PART_MATCH, StartCheck.PART_OPERATOR}) {
            r.engine.applyStartCheckPass(1, c.checkTerm(0), c.checkTimeUs(0), part, 0L, r.now);
        }
        assertEquals(0, c.openChecks());
    }

    @Test
    public void anOlderCoreStaysClosedForGood() {
        for (final boolean behindFirst : new boolean[] {true, false}) {
            final V3Rig r = running();
            if (behindFirst) {
                behind(r);
            }
            close(r, FORWARDER_SESSION);
            sweepAt(r, r.now + N);
            if (!behindFirst) {
                behind(r);
            }
            assertTrue(closed(r));
            assertEquals(CoreRejectReason.CORE_BEHIND, refusedCreate(r));
            assertRefused(r, CoreRejectReason.CORE_BEHIND);
            register(r, 51, SessionClass.FORWARDER);
            assertFalse(closed(r));
            assertTrue(r.globalHas(GateReason.CORE_BEHIND));
        }
    }

    private static void behind(final V3Rig r) {
        r.outcome(1_000_000L, 0, DispatchKind.CREATE.code(), 0, 999L, 0, false); // an order this core never made
        assertTrue(r.globalHas(GateReason.CORE_BEHIND));
    }

    // ---------------------------------------------------------------- the image

    @Test
    public void anImageBeforeTheDeadlineAndOneWhileClosedRestoreEqualAndGoOnEqual() {
        final V3Rig r = running();
        assertRestoresEqual(r);
        close(r, FORWARDER_SESSION);
        final long since = r.now;
        r.now += 2_000_000;
        r.deposit(1, V3Rig.USD, ONE);
        final V3Rig before = assertRestoresEqual(r);
        for (final V3Rig x : new V3Rig[] {r, before}) {
            sweepAt(x, since + N - 1);
            assertFalse(closed(x));
            sweepAt(x, since + N);
            assertTrue(closed(x));
        }
        assertArrayEquals(image(r), image(before));
        final V3Rig closed = assertRestoresEqual(r);
        for (final V3Rig x : new V3Rig[] {r, before, closed}) {
            x.now = since + 3 * N;
            register(x, 51, SessionClass.FORWARDER);
            assertEquals(0, x.globalReasons());
        }
        assertArrayEquals(image(r), image(before));
        assertArrayEquals(image(r), image(closed));
    }

    /** The log time can be past the deadline while the sweep is still to come. */
    @Test
    public void anImageBetweenTheDeadlineAndItsSweepClosesAtTheNextSweep() {
        final V3Rig r = running();
        close(r, FORWARDER_SESSION);
        r.now += 2 * N;
        r.deposit(1, V3Rig.USD, ONE);
        assertFalse(closed(r));
        final V3Rig f = assertRestoresEqual(r);
        for (final V3Rig x : new V3Rig[] {r, f}) {
            sweepAt(x, x.now + 1);
            assertTrue(closed(x));
        }
        assertArrayEquals(image(r), image(f));
    }

    private static V3Rig assertRestoresEqual(final V3Rig r) {
        final V3Rig f = r.fork();
        assertArrayEquals(image(r), image(f));
        assertEquals(deadlines(r), deadlines(f));
        assertEquals(r.engine.noMatchingSince(), f.engine.noMatchingSince());
        return f;
    }

    @Test
    public void anImageWhoseTimeDisagreesWithItsSessionsOrItsGateIsRefused() {
        final V3Rig r = running();
        final long now = r.engine.getLastLogTime();
        assertImageRefused(with(r, now), "since " + now + " with 1 forwarders and 1 bridges registered");
        close(r, FORWARDER_SESSION);
        final long since = r.now;
        assertImageRefused(with(r, 0L), "since 0 with 0 forwarders and 1 bridges registered");
        assertImageRefused(with(r, since + 1), "since " + (since + 1) + " at log time " + since);
        assertImageRefused(with(r, -1L), "since -1 at log time " + since);
        r.engine.gate().addReason(OrderEntryGate.GLOBAL, GateReason.NO_MATCHING);
        assertImageRefused(image(r), "the global gate is closed for it, since " + since);
        r.engine.gate().clearReason(OrderEntryGate.GLOBAL, GateReason.NO_MATCHING);
        sweepAt(r, since + N);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image(r)), 0, image(r).length, V3Rig.preGenesis().engine);
        assertImageRefused(with(r, since + 1), "the global gate is closed for it, since " + (since + 1));
        final V3Rig both = running();
        both.engine.gate().addReason(OrderEntryGate.GLOBAL, GateReason.NO_MATCHING);
        assertImageRefused(image(both), "the global gate is closed for it, since 0");
    }

    @Test
    public void aGateBitOfNoReasonIsRefused() {
        for (final int bit : new int[] {17, 31}) {
            final V3Rig r = running();
            r.engine.gate().restore(OrderEntryGate.GLOBAL, GateState.SUSPENDED, GateReason.ADMIN, 1 | 1 << bit);
            assertImageRefused(image(r), "has a bit of no reason");
        }
        final V3Rig global = running();
        global.engine.gate().addReason(OrderEntryGate.GLOBAL, GateReason.BOOK_PENDING);
        assertImageRefused(image(global), "has a bit of a market gate");
        final V3Rig market = running();
        market.engine.gate().addReason(1, GateReason.NO_MATCHING);
        assertImageRefused(image(market), "has a bit of the global gate");
    }

    /** The image of {@code r} with another time in the section two before the last one. */
    private static byte[] with(final V3Rig r, final long since) {
        final byte[] image = image(r);
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int at = image.length - 10 /* no account lock */ - com.openexchange.core.application.engine.hold.ExchangeHold.IMAGE_BYTES - 6 - BalanceSnapshotCodec.NO_MATCHING_BYTES;
        assertEquals(BalanceSnapshotCodec.SECTION_NO_MATCHING, b.getShort(at - 6));
        b.putLong(at, since);
        return image;
    }

    private static void assertImageRefused(final byte[] image, final String text) {
        final V3Rig f = V3Rig.preGenesis();
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, f.engine);
        final IllegalStateException e = assertThrows(IllegalStateException.class, f.engine::verifyRestoredInvariants);
        assertTrue(e.getMessage(), e.getMessage().contains(text));
    }
}
