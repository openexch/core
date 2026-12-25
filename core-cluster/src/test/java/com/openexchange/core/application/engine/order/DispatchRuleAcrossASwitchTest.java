// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.BehaviourTable;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The matching engine compares a repeated command with the one it took, field by field: a command minted under one core
 * behaviour is repeated by that behaviour's rule after the core moved on, on the same engine and on a restored one.
 */
public class DispatchRuleAcrossASwitchTest {

    /** The rule of a later behaviour: a budget nobody sends today, so any command it builds is told apart. */
    private static final class LaterRule implements DispatchRule {
        private static final long MARK = 77L;

        @Override
        public boolean trading(final CoreEventSink sink, final boolean repeat, final CoreOrder o,
                            final com.openexchange.cluster.time.ClusterTime time) {
            final DispatchKind kind = o.pendingKind == CoreOrder.PK_CANCEL ? DispatchKind.CANCEL
                    : o.pendingKind == CoreOrder.PK_AMEND ? DispatchKind.AMEND : DispatchKind.CREATE;
            DispatchRule.send(sink, repeat, o.pendingDispatchSeq, o.orderId, ((long) o.attempt << 2) | kind.code(), kind,
                    o.userId, o.orderId, 0L, o.marketId, 0, o.side, 0L, 0L, MARK, 0, ReleaseScope.UP_TO, 0L, 0L);
            return false;
        }

        @Override
        public void release(final CoreEventSink sink, final boolean repeat, final ReleaseBacklog.Entry b) {
            DispatchRule.send(sink, repeat, b.dispatchSeq, b.orderId, b.floor, DispatchKind.RELEASE_ID, 0L, 0L, 0L, 0, 0, 0,
                    0L, 0L, MARK, 0, OrderEngine.scopeOf(b.scope), 0L, 0L);
        }

        @Override
        public void orphanCancel(final CoreEventSink sink, final boolean repeat, final ReleaseBacklog.Entry b) {
            DispatchRule.send(sink, repeat, b.dispatchSeq, b.orderId, ((long) b.attempt << 2) | DispatchKind.CANCEL.code(),
                    DispatchKind.CANCEL, b.userId, b.orderId, b.legId, b.marketId, b.meOrderType, b.side, 0L, 0L, MARK, 0,
                    ReleaseScope.UP_TO, 0L, 0L);
        }
    }

    private static DispatchRule rules(final int behaviour) {
        return behaviour == 6 ? new LaterRule() : DispatchRule.of(behaviour);
    }

    private static List<Object> fields(final CoreEngineEvent.MeDispatch d) {
        return List.of(d.dispatchSeq(), d.commandIdHigh(), d.commandIdLow(), d.kind(), d.userId(), d.omsOrderId(), d.oldOrderId(),
                d.marketId(), d.orderType(), d.side(), d.price(), d.quantity(), d.budget(), d.timeInForce(), d.releaseScope(),
                d.expectedOldRemaining(), d.executeBeforeUs());
    }

    private static List<Object> fields(final CoreEngineEvent.MeDispatchReply d) {
        return List.of(d.dispatchSeq(), d.commandIdHigh(), d.commandIdLow(), d.kind(), d.userId(), d.omsOrderId(), d.oldOrderId(),
                d.marketId(), d.orderType(), d.side(), d.price(), d.quantity(), d.budget(), d.timeInForce(), d.releaseScope(),
                d.expectedOldRemaining(), d.executeBeforeUs());
    }

    private static Map<Long, List<Object>> minted(final List<CoreEngineEvent> events) {
        final Map<Long, List<Object>> out = new TreeMap<>();
        for (final CoreEngineEvent e : events) {
            if (e instanceof CoreEngineEvent.MeDispatch d) {
                out.put(d.dispatchSeq(), fields(d));
            }
        }
        return out;
    }

    private static Map<Long, List<Object>> repeated(final CoreEngine engine, final RecordingCoreSink sink) {
        final int from = sink.events().size();
        engine.orders().applyRequestPendingDispatch(1L, 0L, 1024);
        final Map<Long, List<Object>> out = new TreeMap<>();
        for (final CoreEngineEvent e : sink.events().subList(from, sink.events().size())) {
            if (e instanceof CoreEngineEvent.MeDispatchReply d) {
                out.put(d.dispatchSeq(), fields(d));
            }
        }
        return out;
    }

    private static void switchToSix(final V3Rig r) {
        TestBuilds.standIn(r.engine, TestBuilds.NEXT);
        r.engine.orders().useDispatchRules(DispatchRuleAcrossASwitchTest::rules);
        r.engine.applyCoreConfig(V3Genesis.config(V3Genesis.GENESIS_CONFIG_VERSION + 1, 6), r.now);
        assertEquals("precondition: the switch is taken", 6L, r.engine.coreConfig().behaviorVersion());
    }

    private static long resting(final V3Rig r, final long price, final long leg) {
        final long h = r.create(r.limit(1, 0, price * ONE, 2 * ONE));
        assertTrue(r.ack(h, 0, leg));
        return h;
    }

    private static long dead(final V3Rig r, final long price, final long leg) {
        final long h = resting(r, price, leg);
        ReleaseTestSupport.cancel(r, 1, h);
        assertTrue(r.terminal(h, leg, 1, V3Rig.ME_CANCELLED, 0));
        return h;
    }

    /** In flight: a create, an amend, a cancel, UP_TO releases, an ORDER release and an orphan cancel. */
    private static V3Rig everyKindInFlight() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, V3Rig.USD, 100_000 * ONE);
        r.create(r.limit(1, 0, 90 * ONE, ONE));
        r.amend(1, resting(r, 91, 102), 0, 3 * ONE);
        ReleaseTestSupport.cancel(r, 1, resting(r, 92, 103));
        dead(r, 94, 105);
        final long orphan = dead(r, 93, 104); // last: a leg that lives on closes its market
        assertTrue(r.releaseEntry(orphan, (1L << 2) | 3, ReleaseTestSupport.ORDER, ReleaseTestSupport.R_LEG_LIVE));
        assertEquals("fixture: an orphan cancel is in flight", ReleaseBacklog.STAGE_ORPHAN_CANCEL, entry(r, orphan).stage);
        return r;
    }

    private static ReleaseBacklog.Entry entry(final V3Rig r, final long orderId) {
        return ReleaseTestSupport.entry(r, orderId);
    }

    @Test
    public void aRepeatAfterASwitchIsTheCommandThatWasSentFieldForField() {
        final V3Rig r = everyKindInFlight();
        final Map<Long, List<Object>> sent = minted(r.sink.events());
        final Map<Long, List<Object>> before = repeated(r.engine, r.sink);
        final Set<Object> kinds = new HashSet<>();
        before.values().forEach(f -> kinds.add(f.get(3)));
        assertEquals("fixture: every kind is in flight",
                Set.of(DispatchKind.CREATE, DispatchKind.AMEND, DispatchKind.CANCEL, DispatchKind.RELEASE_ID), kinds);
        before.forEach((seq, f) -> assertEquals("before the switch", sent.get(seq), f));

        switchToSix(r);
        assertEquals("after the switch", before, repeated(r.engine, r.sink));

        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(r.engine, image, 0);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        restored.setEventSink(sink);
        TestBuilds.install(restored, TestBuilds.NEXT);
        restored.orders().useDispatchRules(DispatchRuleAcrossASwitchTest::rules);
        BalanceSnapshotCodec.deserialize(image, 0, length, restored);
        restored.verifyRestoredInvariants();
        assertEquals("on a restored member", before, repeated(restored, sink));
    }

    @Test
    public void aCommandMintedAfterTheSwitchFollowsTheNewRuleOnBothSends() {
        final V3Rig r = everyKindInFlight();
        final long head = r.engine.getDispatchSeq();
        switchToSix(r);
        r.mark();
        final var other = r.limit(1, 0, 95 * ONE, ONE);
        other.marketId = 2; // the orphan's market is closed
        final long h = r.create(other);
        assertEquals(6, r.engine.orders().orders().get(h).mintBehaviour);
        final List<Object> first = minted(r.events()).get(head + 1);
        assertEquals("the later rule built it", LaterRule.MARK, first.get(12));
        assertEquals(first, repeated(r.engine, r.sink).get(head + 1));
    }

    @Test
    public void anImageWhoseMintBehaviourDoesNotFitItsCommandIsRefused() {
        everyKindInFlight().fork(); // the untouched state restores
        for (final int bad : new int[] {0, 4, 6}) {
            final V3Rig r = everyKindInFlight();
            r.engine.orders().orders().get(1L).mintBehaviour = bad;
            assertThrows("order, mint behaviour " + bad, IllegalStateException.class, r::fork);
            final V3Rig b = everyKindInFlight();
            entry(b, 5L).mintBehaviour = bad;
            assertThrows("backlog entry, mint behaviour " + bad, IllegalStateException.class, b::fork);
        }
    }

    @Test
    public void aBehaviourWithoutARuleIsRefused() {
        assertThrows(IllegalStateException.class, () -> DispatchRule.of(4));
        assertThrows(IllegalStateException.class, () -> DispatchRule.of(6));
        for (final BehaviourTable.Row row : BehaviourTable.CURRENT.rows()) {
            assertNotNull(DispatchRule.of(row.behaviour()));
        }
    }
}
