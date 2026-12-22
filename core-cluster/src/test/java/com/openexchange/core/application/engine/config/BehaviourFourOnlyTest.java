// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CreateOrderEncoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.EgressChannelsEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderType;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import com.openexchange.core.infrastructure.generated.Side;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.Arrays;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Behaviour 4 remains available alongside the recorded catalog. Before ADOPT, every money and order
 * command is refused. A snapshot that records an unsupported behaviour is refused at restore.
 */
public class BehaviourFourOnlyTest {

    private static final long NOW = 1_700_000_000_000L;

    private static CoreEngine engine(final RecordingCoreSink sink) {
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        e.setEventSink(sink);
        e.setConfigFailFast(() -> { throw new AssertionError("no cross-check stop expected"); });
        return e;
    }

    private static CoreEngineEvent.AdminAck configAck(final RecordingCoreSink sink, final int from) {
        for (final CoreEngineEvent e : sink.events().subList(from, sink.events().size())) {
            if (e instanceof CoreEngineEvent.AdminAck a && a.refTemplateId() == 70) {
                return a;
            }
        }
        throw new AssertionError("no CoreConfig AdminAck");
    }

    // ---------------------------------------------------------------- the production jar

    @Test
    public void theProductionJarSupportsBothGenesisBehaviours() {
        assertArrayEquals(new int[] {4, 5}, CoreConfigStateMachine.SUPPORTED_BEHAVIOR_VERSIONS);
        assertEquals(4L, CoreConfigStateMachine.GENESIS_BEHAVIOR_VERSION);
        final CoreEngine e = engine(new RecordingCoreSink());
        assertFalse("nothing recorded at boot", e.configured());
        assertEquals("no behaviour runs before a CoreConfig", 0L, e.coreConfig().behaviorVersion());
    }

    // ---------------------------------------------------------------- the genesis CoreConfig

    @Test
    public void aGenesisAtBehaviourOneTwoThreeOrSixIsInvalid() {
        for (final long behaviour : new long[] {1L, 2L, 3L, 6L}) {
            final RecordingCoreSink sink = new RecordingCoreSink();
            final CoreEngine e = engine(sink);
            e.applyCoreConfig(V3Genesis.config(1L, behaviour), NOW);
            final CoreEngineEvent.AdminAck ack = configAck(sink, 0);
            assertEquals("behaviour " + behaviour + " at genesis", AdminResult.REJECTED, ack.result());
            assertEquals("behaviour " + behaviour + " at genesis", CoreRejectReason.INVALID.code(), ack.reason());
            assertNull("behaviour " + behaviour + ": nothing recorded", e.coreConfig().recorded());
            assertFalse(e.configured());
            // the log names why (an old ct-genesis adopting behaviour 1 meets this line)
            final String why = e.coreConfig().adoptRefusedReason(V3Genesis.config(1L, behaviour));
            assertTrue(why, why != null && why.startsWith("ADOPT at behaviour " + behaviour + ": this build adopts only behaviour 4"));
        }
        assertNull("a genesis at 4 is not refused", engine(new RecordingCoreSink()).coreConfig()
                .adoptRefusedReason(V3Genesis.config(1L, 4L)));
        final var noGenesisId = V3Genesis.config(1L, 4L);
        noGenesisId.genesisId = 0;
        final String why = engine(new RecordingCoreSink()).coreConfig().adoptRefusedReason(noGenesisId);
        assertTrue(why, why != null && why.startsWith("ADOPT with genesisId 0"));
    }

    @Test
    public void aGenesisAtBehaviourFourIsAdopted() {
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreEngine e = engine(sink);
        e.applyCoreConfig(V3Genesis.config(1L, 4L), NOW);
        assertEquals(AdminResult.ADOPTED, configAck(sink, 0).result());
        assertTrue(e.configured());
        assertEquals(4L, e.coreConfig().behaviorVersion());
        assertNull("a matching node", e.coreConfig().crossCheck());
    }

    @Test
    public void afterTheGenesisAStepDownIsInvalid() {
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreEngine e = engine(sink);
        V3Genesis.adopt(e, NOW);
        long version = V3Genesis.GENESIS_CONFIG_VERSION;
        for (final long behaviour : new long[] {1L, 2L, 3L}) {
            final int from = sink.events().size();
            e.applyCoreConfig(V3Genesis.config(++version, behaviour), NOW);
            final CoreEngineEvent.AdminAck ack = configAck(sink, from);
            assertEquals("behaviour " + behaviour + " after 4", AdminResult.REJECTED, ack.result());
            assertEquals(CoreRejectReason.INVALID.code(), ack.reason());
            assertEquals("still 4", 4L, e.coreConfig().behaviorVersion());
        }
    }

    // ---------------------------------------------------------------- nothing runs before the genesis CoreConfig

    @Test
    public void engineCommandsBeforeAnyCoreConfigAreRefusedAndNothingMoves() {
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreEngine e = engine(sink);
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(1);
        d.setAssetId(0);
        d.setAmount(10 * ONE);
        d.setRequestIdHigh(1);
        d.setRequestIdLow(1);
        e.applyCommand(CoreEngine.CMD_DEPOSIT, d, NOW);
        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setUserId(1);
        w.setAssetId(0);
        w.setAmount(ONE);
        e.applyCommand(CoreEngine.CMD_WITHDRAW, w, NOW);
        final com.openexchange.core.domain.commands.CreateOrderCommand c = new com.openexchange.core.domain.commands.CreateOrderCommand();
        c.reset();
        c.userId = 1;
        c.marketId = 1;
        c.price = 100 * ONE;
        c.quantity = ONE;
        c.requestIdHigh = 1;
        c.requestIdLow = 2;
        e.orders().applyCreate(c, NOW);
        e.onMeTrade(1, 1, 1, 1, 101, 1, 202, 2, 100 * ONE, ONE, true, NOW, 1, 2, V3Genesis.GENESIS_ID, NOW);
        assertEquals("no output at all", 0, sink.events().size());
        assertEquals("no account", 0, e.accountCount());
        assertEquals("no order", 0L, e.getNextOrderId());
        assertEquals("no trade", 0L, e.getLastAppliedTradeId());
        assertEquals("four refusals counted", 4L, e.unconfiguredRefusedCount());
    }

    @Test
    public void wireCommandsBeforeAnyCoreConfigAreRefusedAndNothingMoves() {
        final V3Rig r = V3Rig.preGenesis();
        final long treasury = r.openSession(30, SessionClass.TREASURY);
        r.dispatch(treasury, register(r, SessionClass.TREASURY));
        final long gateway = r.openSession(31, SessionClass.GATEWAY);
        r.dispatch(gateway, register(r, SessionClass.GATEWAY));
        assertTrue("RegisterSession is served before the genesis", r.engine.sessions().get(gateway).isRegistered());

        r.mark();
        r.dispatch(treasury, deposit(r, 77L));
        CoreEngineEvent.OrderReject rej = r.first(CoreEngineEvent.OrderReject.class);
        assertEquals("Deposit before the genesis", CoreRejectReason.GATE_CLOSED, rej.reason());
        assertEquals(DepositEncoder.TEMPLATE_ID, rej.refTemplateId());
        assertEquals(77L, rej.correlationId());
        assertEquals("no balance line", 0, r.count(CoreEngineEvent.Balance.class));

        r.mark();
        r.dispatch(gateway, create(r, 78L));
        rej = r.first(CoreEngineEvent.OrderReject.class);
        assertEquals("CreateOrder before the genesis", CoreRejectReason.GATE_CLOSED, rej.reason());
        assertEquals(CreateOrderEncoder.TEMPLATE_ID, rej.refTemplateId());

        r.mark();
        r.dispatchTrusted(deposit(r, 79L));
        assertEquals("the trusted path too", CoreRejectReason.GATE_CLOSED, r.first(CoreEngineEvent.OrderReject.class).reason());

        assertEquals("nothing moved", 0, r.engine.accountCount());
        assertEquals(0L, r.engine.getNextOrderId());

        // served before the genesis: SetMoneyJournal (the genesis arms the journal first) and the read-only queries
        r.mark();
        r.dispatchTrusted(setMoneyJournal(r));
        assertTrue(r.engine.isMoneyJournalEnabled());
        r.dispatchTrusted(queryFeed(r));
        assertEquals(1, r.count(CoreEngineEvent.FeedPositionReport.class));
        assertEquals("no refusal for either", 0, r.count(CoreEngineEvent.OrderReject.class));
        assertEquals(3L, r.demuxer.unconfiguredRefusedCount());

        // the genesis CoreConfig opens the way: the same Deposit now applies
        V3Genesis.adopt(r.engine, r.now);
        r.mark();
        r.dispatch(treasury, deposit(r, 80L));
        assertEquals(0, r.count(CoreEngineEvent.OrderReject.class));
        assertEquals(10 * ONE, r.total(5, 0));
    }

    /**
     * The engine-side belt: every engine entry point that mutates replicated state is refused (counted, no reply) before
     * the genesis, the admin ones included, so the rule holds for every caller of the engine, not only the demuxer. The
     * same calls after the genesis do act (the control).
     */
    @Test
    public void everyEngineMutatorRefusesBeforeTheGenesisAndActsAfterIt() {
        for (final boolean genesis : new boolean[] {false, true}) {
            final RecordingCoreSink sink = new RecordingCoreSink();
            final CoreEngine e = engine(sink);
            if (genesis) {
                V3Genesis.boot(e, NOW);
                e.applyOrderEntryGate(89L, com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL,
                        com.openexchange.core.domain.GateState.OPEN, com.openexchange.core.domain.GateReason.ADMIN, NOW);
                e.applyCommand(CoreEngine.CMD_DEPOSIT, depositCommand(9, 0, 1_000 * ONE), NOW);
                e.applyCommand(CoreEngine.CMD_DEPOSIT, depositCommand(10, 1, 10 * ONE), NOW);
                e.orders().applyCreate(createCommand(9, 0, 3), NOW);
                e.orders().applyCreate(createCommand(10, 1, 4), NOW);
            }
            final int from = sink.events().size();
            final long refusedBefore = e.unconfiguredRefusedCount();
            final int globalBits = e.gate().reasons(com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL);
            e.applyCoreLimitsSet(91L, 1L, 60_000L, 64, 1_024, NOW);
            e.orders().applyRiskConfigSet(riskConfig(), NOW);
            e.orders().applyCircuitBreaker(92L, 2, true, NOW);
            e.orders().applyQuarantine(93L, 1L, NOW);
            e.suspendGateInternally(com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL,
                    com.openexchange.core.domain.GateReason.ME_CAPACITY);
            e.suspendGateInternally(1, com.openexchange.core.domain.GateReason.ME_LEG_LIVE);
            // the ledger's half of a trade: its judging step refuses before the genesis; after it the money moves
            final boolean settled = e.admitSettle(settleCommand(), NOW);
            if (settled) {
                e.applySettle(settleCommand(), NOW);
            }
            final String when = genesis ? "after the genesis" : "before the genesis";
            if (!genesis) {
                assertEquals(when + ": no output at all", 0, sink.events().size() - from);
                assertEquals(when + ": seven refusals counted", refusedBefore + 7, e.unconfiguredRefusedCount());
                assertFalse(when, settled);
                assertNull(when + ": nothing moved", e.virginBreach());
                assertEquals(when, globalBits, e.gate().reasons(com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL));
                continue;
            }
            assertEquals(when + ": none refused", refusedBefore, e.unconfiguredRefusedCount());
            assertEquals(when + ": the limits record taken", 1L, e.limits().version());
            assertEquals(when + ": the risk record taken", 1L, e.orders().market(1).configVersion);
            assertTrue(when + ": the breaker tripped", e.orders().market(2).breakerTripped);
            assertTrue(when + ": order 1 quarantined",
                    e.orders().orders().get(1L).has(com.openexchange.core.application.engine.order.CoreOrder.F_QUARANTINED));
            assertTrue(when + ": the internal gate bits set", (e.gate().reasons(1)
                    & (1 << com.openexchange.core.domain.GateReason.ME_LEG_LIVE.code())) != 0);
            assertTrue(when + ": the settle applied", settled);
            assertEquals(when, 1L, e.getLastAppliedTradeId());
        }
    }

    /**
     * A MarketTick (the FORWARDER's feed frame) before the genesis is counted and dropped like the ME's feed frames: no
     * reply per tick (the next tick supersedes it), nothing recorded.
     */
    @Test
    public void aMarketTickBeforeTheGenesisIsCountedAndDroppedWithNoReply() {
        final V3Rig r = V3Rig.preGenesis();
        final long forwarder = r.openSession(33, SessionClass.FORWARDER);
        r.dispatch(forwarder, register(r, SessionClass.FORWARDER));
        for (final long session : new long[] {forwarder, -1L}) {
            r.mark();
            final int len = tick(r);
            if (session < 0) {
                r.dispatchTrusted(len);
            } else {
                r.dispatch(session, len);
            }
            assertEquals("session " + session + ": no reply", 0, r.events().size());
        }
        assertEquals("both counted", 2L, r.demuxer.unconfiguredRefusedCount());
        assertEquals("no tick recorded", 0L, r.engine.orders().market(1).bookVersion);
        assertNull(r.engine.virginBreach());
    }

    // ---------------------------------------------------------------- the genesis needs a virgin ledger

    @Test
    public void aVirginLedgerIsWhatThePreGenesisLogLeavesBehind() {
        final V3Rig r = V3Rig.preGenesis();
        final long gateway = r.openSession(31, SessionClass.GATEWAY);
        r.dispatch(gateway, register(r, SessionClass.GATEWAY));
        r.dispatch(gateway, deposit(r, 70L));
        r.dispatch(gateway, create(r, 71L));
        r.dispatchTrusted(setMoneyJournal(r));
        r.dispatchTrusted(queryFeed(r));
        assertNull("sessions, the journal arm flag and the log time are allowed before the genesis", r.engine.virginBreach());
        final ExpandableArrayBuffer img = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(r.engine, img, 0);
        final CoreEngine restored = engine(new RecordingCoreSink());
        BalanceSnapshotCodec.deserialize(img, 0, length, restored);
        restored.verifyRestoredInvariants();
        final RecordingCoreSink sink = new RecordingCoreSink();
        restored.setEventSink(sink);
        restored.applyCoreConfig(V3Genesis.config(1L, 4L), NOW);
        assertEquals("the restored virgin ledger adopts", AdminResult.ADOPTED, configAck(sink, 0).result());
    }

    /** Each thing only a money or order command leaves behind, set on an engine with no CoreConfig. */
    private static final java.util.Map<String, java.util.function.Consumer<CoreEngine>> DIRT = dirt();

    private static java.util.Map<String, java.util.function.Consumer<CoreEngine>> dirt() {
        final java.util.Map<String, java.util.function.Consumer<CoreEngine>> m = new java.util.LinkedHashMap<>();
        m.put("account", e -> e.getOrCreateAccount(9).deposit(0, ONE));
        m.put("lastAppliedTradeId", e -> e.setLastAppliedTradeId(1));
        m.put("consumePosition", e -> e.setConsumePosition(1));
        m.put("journalSeq", e -> e.setJournalSeq(1));
        m.put("nextOrderId", e -> e.setNextOrderId(1));
        m.put("eventSeq", e -> e.setEventSeq(1));
        m.put("dispatchSeq", e -> e.setDispatchSeq(1));
        m.put("gate", e -> e.gate().addReason(2, com.openexchange.core.domain.GateReason.ADMIN));
        m.put("limits record", e -> e.restoreLimits(1, 60_000L, 64, com.openexchange.core.application.engine.config.CoreLimits
                .DEFAULT_ORDER_EVENT_RING_CAPACITY));
        m.put("request", e -> e.orders().requests().setNextRequestSeq(2));
        m.put("user risk", e -> e.orders().userOrCreate(9));
        m.put("market risk", e -> e.orders().market(1).configVersion = 1);
        m.put("breaker", e -> e.orders().market(2).breakerTripped = true);
        m.put("stops wait", e -> e.orders().market(2).stopsWait = true);
        m.put("worked once", e -> e.orders().market(2).stopsWaitTradeId = 0);
        m.put("tick", e -> e.orders().market(3).bookVersion = 5);
        return m;
    }

    @Test
    public void adoptOnANonVirginLedgerIsRefusedAndNamesWhatItFound() {
        for (final var d : DIRT.entrySet()) {
            final RecordingCoreSink sink = new RecordingCoreSink();
            final CoreEngine e = engine(sink);
            d.getValue().accept(e);
            final String why = e.virginBreach();
            assertTrue(d.getKey() + ": " + why, why != null);
            e.applyCoreConfig(V3Genesis.config(1L, 4L), NOW);
            final CoreEngineEvent.AdminAck ack = configAck(sink, 0);
            assertEquals(d.getKey(), AdminResult.REJECTED, ack.result());
            assertEquals(d.getKey(), CoreRejectReason.INVALID.code(), ack.reason());
            assertFalse(d.getKey() + ": nothing recorded", e.configured());
            assertEquals(d.getKey(), 1L, e.adoptOnNonVirginRefusedCount());
            assertEquals(d.getKey() + ": the ADOPT is a refusal, not a recorded config", 1L, e.coreConfig().rejectCount());
            assertThrows(d.getKey() + ": a restore with this state is refused too", IllegalStateException.class,
                    e::verifyRestoredInvariants);
        }
    }

    /**
     * The verifier's probe: a live image (genesis, a deposit) with its CoreConfig and feed sections (8, 10, 11, 12)
     * stripped decodes as an image with no CoreConfig; it must be refused at restore (the applier fails), and an ADOPT
     * on top of the decoded ledger must be refused, so the money never rides into a new genesis.
     */
    @Test
    public void aStrippedImageThatHoldsMoneyIsRefusedAtRestoreAndCannotBeAdopted() {
        final CoreEngine live = engine(new RecordingCoreSink());
        V3Genesis.boot(live, NOW);
        live.applyCommand(CoreEngine.CMD_DEPOSIT, depositCommand(5, 0, 10 * ONE), NOW);
        assertEquals("precondition: the deposit applied", 10 * ONE, live.account(5).available(0));
        final ExpandableArrayBuffer img = new ExpandableArrayBuffer();
        final int fullLength = BalanceSnapshotCodec.serialize(live, img, 0);
        final byte[] full = Arrays.copyOf(img.byteArray(), fullLength);
        final byte[] stripped = strip(full, BalanceSnapshotCodec.SECTION_CORE_CONFIG, BalanceSnapshotCodec.SECTION_FEED_STATE,
                BalanceSnapshotCodec.SECTION_ME_LINK, BalanceSnapshotCodec.SECTION_FEED_HALTS);

        // the codec alone decodes it (a well-formed image of an unconfigured core) ...
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreEngine decoded = engine(sink);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(stripped), 0, stripped.length, decoded);
        assertFalse(decoded.configured());
        assertEquals("the money is in it", 10 * ONE, decoded.account(5).available(0));
        // ... the restore invariants refuse it
        final IllegalStateException x = assertThrows(IllegalStateException.class, decoded::verifyRestoredInvariants);
        assertTrue(x.getMessage(), x.getMessage().contains("records no CoreConfig but is not virgin: 1 account(s), first user 5"));
        // ... and a genesis on top of it is refused
        decoded.applyCoreConfig(V3Genesis.config(1L, 4L), NOW);
        assertEquals(AdminResult.REJECTED, configAck(sink, 0).result());
        assertFalse("not adopted", decoded.configured());

        // through the applier (the restore path a member and a shadow take): refused and the instance failed
        final com.openexchange.core.infrastructure.persistence.CoreLogApplier applier = applier();
        final IllegalStateException y = assertThrows(IllegalStateException.class, () -> restore(applier, stripped));
        assertTrue(y.getMessage(), y.getMessage().contains("not virgin"));
        assertTrue("a refused restore fails the instance", applier.failed());
        assertThrows("a failed instance refuses every later entry", IllegalStateException.class,
                () -> applier.serialize(new ExpandableArrayBuffer()));

        // control: the full image restores through the applier
        final com.openexchange.core.infrastructure.persistence.CoreLogApplier ok = applier();
        restore(ok, full);
        assertFalse(ok.failed());
        assertEquals(10 * ONE, ok.engine().account(5).available(0));
    }

    // ---------------------------------------------------------------- restore

    @Test
    public void aSnapshotRecordedUnderAnotherBehaviourIsRefusedAtRestore() {
        final CoreEngine a = engine(new RecordingCoreSink());
        V3Genesis.boot(a, NOW);
        final ExpandableArrayBuffer img = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(a, img, 0);
        final byte[] image = Arrays.copyOf(img.byteArray(), length);
        final int behaviourAt = sectionPayload(image, BalanceSnapshotCodec.SECTION_CORE_CONFIG) + 8;

        // control: the image as written restores
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, length, engine(new RecordingCoreSink()));

        for (final long behaviour : new long[] {1L, 2L, 3L, 6L}) {
            final byte[] patched = image.clone();
            new UnsafeBuffer(patched).putLong(behaviourAt, behaviour);
            final CoreEngine b = engine(new RecordingCoreSink());
            final IllegalStateException x = assertThrows(IllegalStateException.class,
                    () -> BalanceSnapshotCodec.deserialize(new UnsafeBuffer(patched), 0, length, b));
            assertTrue(x.getMessage(), x.getMessage().contains("records behaviour " + behaviour));
            assertNull("behaviour " + behaviour + ": no config installed", b.coreConfig().recorded());
            // Sections 1 to 7 were decoded into the engine before section 8 threw: what keeps that partial state from
            // serving is that the restore path fails the instance (CoreLogApplier.restore), asserted here
            final com.openexchange.core.infrastructure.persistence.CoreLogApplier applier = applier();
            final IllegalStateException y = assertThrows(IllegalStateException.class, () -> restore(applier, patched));
            assertTrue(y.getMessage(), y.getMessage().contains("records behaviour " + behaviour));
            assertTrue("behaviour " + behaviour + ": the applier is failed", applier.failed());
            assertThrows("behaviour " + behaviour + ": a failed applier refuses every later entry", IllegalStateException.class,
                    () -> applier.serialize(new ExpandableArrayBuffer()));
        }
    }

    private static com.openexchange.core.infrastructure.persistence.CoreLogApplier applier() {
        final com.openexchange.core.infrastructure.persistence.CoreLogApplier a =
                new com.openexchange.core.infrastructure.persistence.CoreLogApplier(() -> {
                    throw new AssertionError("no cross-check stop expected");
                });
        a.setEventSink(new RecordingCoreSink());
        return com.openexchange.core.TestClusterTime.bound(a); // as a member binds before it reads an image
    }

    /** {@code payload} sealed in the kit envelope, as a snapshot image is offered to a restore (exactly the image's bytes). */
    private static UnsafeBuffer seal(final byte[] payload) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer(payload.length + 1024);
        b.putBytes(com.openexchange.cluster.SnapshotEnvelope.payloadOffset(), payload);
        final int length = new com.openexchange.cluster.SnapshotEnvelope().seal(b, payload.length);
        return new UnsafeBuffer(Arrays.copyOf(b.byteArray(), length));
    }

    private static void restore(final com.openexchange.core.infrastructure.persistence.CoreLogApplier applier, final byte[] payload) {
        final UnsafeBuffer image = seal(payload);
        applier.restore(image, image.capacity());
    }

    /** A v9 image with sections {@code ids} removed (the section count lowered, everything else byte for byte). */
    private static byte[] strip(final byte[] image, final short... ids) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int head = 8 + 7 * 8 + 1 + 1;
        final int count = b.getInt(head);
        final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        out.write(image, 0, head);
        final java.io.ByteArrayOutputStream body = new java.io.ByteArrayOutputStream();
        int kept = 0;
        int pos = head + 4;
        for (int i = 0; i < count; i++) {
            final short sid = b.getShort(pos);
            final int len = b.getInt(pos + 2);
            boolean drop = false;
            for (final short id : ids) {
                drop |= id == sid;
            }
            if (!drop) {
                body.write(image, pos, 6 + len);
                kept++;
            }
            pos += 6 + len;
        }
        final UnsafeBuffer c = new UnsafeBuffer(new byte[4]);
        c.putInt(0, kept);
        out.write(c.byteArray(), 0, 4);
        out.write(body.toByteArray(), 0, body.size());
        if (kept != count - ids.length) {
            throw new AssertionError("not every section to strip was present");
        }
        return out.toByteArray();
    }

    /** The payload offset of section {@code id} in a v9 image. */
    private static int sectionPayload(final byte[] image, final short id) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int head = 8 + 7 * 8 + 1 + 1;
        final int count = b.getInt(head);
        int pos = head + 4;
        for (int i = 0; i < count; i++) {
            final short sid = b.getShort(pos);
            final int len = b.getInt(pos + 2);
            if (sid == id) {
                return pos + 6;
            }
            pos += 6 + len;
        }
        throw new AssertionError("no section " + id);
    }

    // ---------------------------------------------------------------- commands and frames

    private static DepositCommand depositCommand(final long user, final int asset, final long amount) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(user);
        d.setAssetId(asset);
        d.setAmount(amount);
        return d;
    }

    private static com.openexchange.core.domain.commands.CreateOrderCommand createCommand(final long user, final int side,
                                                                                          final long request) {
        final com.openexchange.core.domain.commands.CreateOrderCommand c = new com.openexchange.core.domain.commands.CreateOrderCommand();
        c.reset();
        c.userId = user;
        c.marketId = 1;
        c.side = side;
        c.price = 100 * ONE;
        c.quantity = ONE;
        c.requestIdHigh = 1;
        c.requestIdLow = request;
        return c;
    }

    private static com.openexchange.core.domain.commands.RiskConfigSetCommand riskConfig() {
        final com.openexchange.core.domain.commands.RiskConfigSetCommand c = new com.openexchange.core.domain.commands.RiskConfigSetCommand();
        c.reset();
        c.correlationId = 90L;
        c.configVersion = 1L;
        c.marketId = 1;
        c.minQuantity = 1L;
        c.maxQuantity = Long.MAX_VALUE;
        c.minNotional = 0L;
        c.maxNotional = Long.MAX_VALUE;
        c.priceCollarBps = 2_000;
        c.maxOrdersPerSec = 100;
        c.maxOrdersPerMin = 1_000;
        c.maxOpenOrders = 400;
        c.maxPositionPerMarket = Long.MAX_VALUE;
        c.marketBuySlippageBps = 500;
        return c;
    }

    /** Trade 1 between the two orders {@link #createCommand} makes (user 10 sells into user 9's bid). */
    private static com.openexchange.core.domain.commands.SettleCommand settleCommand() {
        final com.openexchange.core.domain.commands.SettleCommand c = new com.openexchange.core.domain.commands.SettleCommand();
        c.reset();
        c.setTradeId(1);
        c.setMarketId(1);
        c.setTakerOrderId(2);
        c.setTakerUserId(10);
        c.setMakerOrderId(1);
        c.setMakerUserId(9);
        c.setPrice(100 * ONE);
        c.setQuantity(ONE / 2);
        c.setTakerIsBuy(false);
        return c;
    }

    private static int tick(final V3Rig r) {
        final com.openexchange.core.infrastructure.generated.MarketTickEncoder e =
                new com.openexchange.core.infrastructure.generated.MarketTickEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                        .marketId(1).bookVersion(7).bestBid(99 * ONE).bestAsk(101 * ONE).lastTradePrice(0).lastTradeId(0)
                        .meEpoch(V3Genesis.GENESIS_ID);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    // ---------------------------------------------------------------- frames

    private static int register(final V3Rig r, final SessionClass cls) {
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .correlationId(8_000).sessionClass(cls).readerKind((short) 0).resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        final EgressChannelsEncoder ch = e.channels().clear();
        ch.acks(true).control(true).balances(true);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int deposit(final V3Rig r, final long correlationId) {
        final DepositEncoder e = new DepositEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .correlationId(correlationId).userId(5).assetId(0).amount(10 * ONE).requestIdHigh(1).requestIdLow(correlationId);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int create(final V3Rig r, final long correlationId) {
        final CreateOrderEncoder e = new CreateOrderEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .correlationId(correlationId).userId(5).requestIdHigh(1).requestIdLow(correlationId).marketId(1)
                .side(Side.BUY).orderType(OrderType.LIMIT).timeInForce(TimeInForce.GTC).price(100 * ONE).quantity(ONE);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int setMoneyJournal(final V3Rig r) {
        final SetMoneyJournalEncoder e = new SetMoneyJournalEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .correlationId(81L).enabled(BoolFlag.TRUE);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int queryFeed(final V3Rig r) {
        final QueryFeedPositionEncoder e = new QueryFeedPositionEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .correlationId(82L);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }
}
