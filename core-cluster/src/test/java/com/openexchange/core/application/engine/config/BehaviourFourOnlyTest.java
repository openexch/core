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
 * The core runs behaviour 4 and nothing else: the genesis records 4 directly (behaviours 1, 2, 3 and 5 are INVALID at
 * ADOPT), no behaviour runs before the genesis CoreConfig (every money and order command is refused and nothing moves),
 * and a snapshot that records any other behaviour is refused at restore.
 */
public class BehaviourFourOnlyTest {

    private static final long NOW = 1_700_000_000_000L;

    private static CoreEngine engine(final RecordingCoreSink sink) {
        final CoreEngine e = new CoreEngine();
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
    public void theProductionJarRunsBehaviourFourOnly() {
        assertArrayEquals(new int[] {4}, CoreConfigStateMachine.SUPPORTED_BEHAVIOR_VERSIONS);
        assertEquals(4L, CoreConfigStateMachine.GENESIS_BEHAVIOR_VERSION);
        final CoreEngine e = engine(new RecordingCoreSink());
        assertFalse("nothing recorded at boot", e.configured());
        assertEquals("no behaviour runs before a CoreConfig", 0L, e.coreConfig().behaviorVersion());
    }

    // ---------------------------------------------------------------- the genesis CoreConfig

    @Test
    public void aGenesisAtBehaviourOneTwoThreeOrFiveIsInvalid() {
        for (final long behaviour : new long[] {1L, 2L, 3L, 5L}) {
            final RecordingCoreSink sink = new RecordingCoreSink();
            final CoreEngine e = engine(sink);
            e.applyCoreConfig(V3Genesis.config(1L, behaviour), NOW);
            final CoreEngineEvent.AdminAck ack = configAck(sink, 0);
            assertEquals("behaviour " + behaviour + " at genesis", AdminResult.REJECTED, ack.result());
            assertEquals("behaviour " + behaviour + " at genesis", CoreRejectReason.INVALID.code(), ack.reason());
            assertNull("behaviour " + behaviour + ": nothing recorded", e.coreConfig().recorded());
            assertFalse(e.configured());
        }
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

        for (final long behaviour : new long[] {1L, 2L, 3L, 5L}) {
            final byte[] patched = image.clone();
            new UnsafeBuffer(patched).putLong(behaviourAt, behaviour);
            final CoreEngine b = engine(new RecordingCoreSink());
            final IllegalStateException x = assertThrows(IllegalStateException.class,
                    () -> BalanceSnapshotCodec.deserialize(new UnsafeBuffer(patched), 0, length, b));
            assertTrue(x.getMessage(), x.getMessage().contains("records behaviour " + behaviour));
            assertNull("behaviour " + behaviour + ": nothing installed", b.coreConfig().recorded());
        }
    }

    /** The payload offset of section {@code id} in a v8 image. */
    private static int sectionPayload(final byte[] image, final short id) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int head = 8 + 7 * 8 + 1;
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
