// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.infrastructure.routed.*;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import com.openexchange.core.infrastructure.metrics.CoreMetricsBody;
import com.openexchange.core.infrastructure.metrics.CoreNodeMetrics;
import com.openexchange.core.infrastructure.metrics.OrderEngineMetrics;
import com.openexchange.core.infrastructure.status.ConfigStatus;
import com.openexchange.core.infrastructure.status.ConfigStatusJson;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.*;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.*;
import static org.junit.Assert.*;

/** Two independent journal sequences, one OMS, one global settlement sequence and one global dispatch sequence. */
public class RoutedMatchFeedsTest {
    private static final long A = 7200, B = 3200, PX = 12 * ONE, NOW = 1_700_000_000_000L;

    private static MarketDef route(MarketDef m, long epoch) {
        return new MarketDef(m.marketId(), m.symbol(), m.baseAssetId(), m.quoteAssetId(), m.tickSize(),
                m.minPrice(), m.maxPrice(), m.lotSize(), epoch);
    }

    private static CoreConfigCommand routed(int count) {
        CoreConfigCommand c = catalog(count);
        c.behaviorVersion = 6;
        c.maxWireVersion = 13;
        for (int i = 0; i < count; i++) {
            c.markets[i] = route(c.markets[i], i % 2 == 0 ? A : B);
        }
        return c;
    }

    private static boolean bind(CoreEngine e, long epoch) {
        return e.onMeEngineConfig(1, 1, epoch, 1, 2, 10, 13,
                com.openexchange.core.domain.ConfigDecision.FRESH, NOW, id -> fail("unexpected revocation"));
    }

    private static void open(CoreEngine e) {
        e.applyOrderEntryGate(2, 0, GateState.OPEN, GateReason.ADMIN, NOW);
    }

    private static OrderRig ready() {
        OrderRig r = new OrderRig(routed(4));
        assertTrue(bind(r.engine, A));
        assertTrue(bind(r.engine, B));
        open(r.engine);
        assertTrue(r.engine.gate().admits(1));
        return r;
    }

    private static MeReleaseView release(long epoch, long seq, long size) {
        MeReleaseView v = new MeReleaseView();
        v.meEpoch = epoch;
        v.journalSeq = seq;
        v.egressSeq = seq * 10;
        v.ledgerCapacity = 10;
        v.ledgerSize = size;
        return v;
    }

    @Test
    public void schemaThirteenCannotReplayCatalogOnlyLogTerms() {
        var own = com.openexchange.core.infrastructure.persistence.CoreMemberCompat.MEMBER_COMPAT;
        assertTrue(own.generation() >= 5);
        assertFalse(own.compatibleWith(com.openexchange.cluster.MemberCompat.of(4, 0)));
    }

    @Test
    public void aNegativeFreshPositionDoesNotBindOrPoisonTheNextSnapshot() {
        OrderRig r = new OrderRig(routed(4));
        var demux = new CoreSbeDemuxer(r.engine);
        var buf = new ExpandableArrayBuffer();
        r.engine.sessions().open(42, ClusterPrincipal.anyUser(ClusterSessionClass.BRIDGE, 1).encode());
        var register = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                .sessionClass(SessionClass.BRIDGE).readerKind((short) 0)
                .resumable(BoolFlag.TRUE).identity(42).sourceEpoch(A);
        register.channels().clear().acks(true);
        demux.dispatch(42, buf, 0, 8 + register.encodedLength(), NOW);
        assertTrue(r.engine.sessions().get(42).isRegistered());
        var fresh = new MeEngineConfigEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                .egressSeq(-1).journalSeq(1).meEpoch(A).configVersion(1).behaviorVersion(2)
                .ledgerCapacity(10).maxWireVersion(13).decision(ConfigDecision.FRESH);
        demux.dispatch(42, buf, 0, 8 + fresh.encodedLength(), NOW);
        var source = r.engine.feeds().source(A);
        assertEquals(0, source.boundMeEpoch());
        assertEquals(0, source.position());
        assertEquals(0, source.lastAppliedJournalSeq());
        assertTrue(source.latched());
        assertArrayEquals(image(r.engine), image(restore(image(r.engine))));
    }

    @Test
    public void immutableRoutesRequireIndependentEpochsAndFreshBindings() {
        CoreConfigStateMachine state = new CoreConfigStateMachine();
        CoreConfigCommand c = routed(2);
        for (long bad : new long[] {-1, 0, c.genesisId, A}) {
            c.markets[1] = route(c.markets[1], bad);
            assertEquals(INVALID, state.decide(c));
        }
        c.markets[1] = route(c.markets[1], B);
        c.maxWireVersion = 12;
        assertEquals(INVALID, state.decide(c));
        c.maxWireVersion = 13;
        assertEquals(ADOPT, state.decide(c));
        state.apply(ADOPT, c);
        c.configVersion++;
        c.markets[1] = route(c.markets[1], B + 1);
        assertEquals(INVALID, state.decide(c));

        OrderRig r = new OrderRig(routed(4));
        assertEquals(2, r.engine.feeds().count());
        assertSame(r.engine.feeds().market(1), r.engine.feeds().market(3));
        assertFalse(bind(r.engine, 99));
        assertTrue(bind(r.engine, A));
        open(r.engine);
        assertFalse(r.engine.gate().admits(1));
        CoreEngine restored = restore(image(r.engine));
        var status = ConfigStatus.of(restored.configReport(), NOW, 44L);
        var json = ConfigStatusJson.render(status, 1, "build", NOW);
        assertTrue(json.contains("\"meEpoch\":3200,\"boundMeEpoch\":0"));
        assertTrue(json.contains("\"meEpoch\":7200,\"boundMeEpoch\":7200"));
        String metrics = new CoreMetricsBody(new CoreNodeMetrics())
                .include(OrderEngineMetrics.of(restored.metricsView())).render();
        assertTrue(metrics.contains("core_market_feed_cursor{market=\"1\"} 1"));
        assertTrue(metrics.contains("core_market_feed_bound{market=\"2\"} 0"));
        assertTrue(bind(restored, B));
        open(restored);
        assertTrue(restored.gate().admits(1));
        assertArrayEquals(image(ready().engine), image(restored));
    }

    private static void orders(OrderRig r, int m, int buyer) {
        r.deposit(buyer, m - 1, PX * 3);
        r.deposit(buyer + 1, m, 3 * ONE);
        r.create(r.limit(buyer, m, 0, PX, 2 * ONE));
        r.create(r.limit(buyer + 1, m, 1, PX, 2 * ONE));
    }

    private static boolean trade(CoreEngine e, long epoch, int market, long buyId, long user) {
        return e.onMeTrade(epoch == A ? 20 : 2, 2, 1, market, 101, user, 102, user + 1, PX, 2 * ONE,
                true, NOW, buyId, buyId + 1, epoch, NOW);
    }

    @Test
    public void interleavingFirstTradeOnEachSourcePreservesCanonicalReplayAndBothSides() {
        OrderRig r = ready();
        orders(r, 1, 11);
        orders(r, 2, 13);
        assertTrue(trade(r.engine, A, 1, 1, 11));
        assertEquals(0, r.engine.feeds().source(A).pending());
        assertEquals(2, r.engine.feeds().source(B).pending());
        CoreEngine restored = restore(image(r.engine));
        assertEquals(2, restored.feeds().source(B).pending());
        for (CoreEngine e : new CoreEngine[] {r.engine, restored}) {
            assertTrue(trade(e, B, 2, 3, 13));
            assertTrue(trade(e, A, 1, 1, 11)); // duplicate after a different ME advanced
            assertTrue(trade(e, B, 2, 3, 13));
            assertEquals(2L, e.getLastAppliedTradeId());
            assertEquals(1L, e.orders().market(2).lastTradeId);
            assertEquals(2 * ONE, e.account(11).available(1));
            assertEquals(2 * ONE, e.account(13).available(2));
            assertEquals(2 * PX, e.account(12).available(0));
            assertEquals(2 * PX, e.account(14).available(1));
            assertEquals(20, e.feeds().source(A).position());
            assertEquals(2, e.feeds().source(B).position());
            e.verifyRestoredInvariants();
        }
        assertArrayEquals(image(r.engine), image(restored));
        assertArrayEquals(image(restored), image(restore(image(restored))));
        assertEquals(4, restored.orders().backlog().size());
        // First entry is ours, the second is foreign. Neither may have been removed.
        assertFalse(restored.onMeRelease(release(A, 3, 1).add(1, 3, 1, 0, 1).add(3, 3, 1, 0, 1), NOW));
        assertEquals(4, restored.orders().backlog().size());
        assertEquals(2, restored.feeds().source(A).lastAppliedJournalSeq());
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, restored.feeds().source(A).haltReason());
        assertFalse(restored.feeds().source(B).latched());
    }

    @Test
    public void aLiveForeignCreateWithNoReleaseBacklogRejectsTheWholeGroup() {
        OrderRig r = ready();
        orders(r, 1, 11);
        orders(r, 2, 13);
        assertTrue(trade(r.engine, A, 1, 1, 11));
        for (CoreEngine e : new CoreEngine[] {r.engine, restore(image(r.engine))}) {
            assertEquals(2, e.orders().backlog().size());
            assertNull(e.orders().backlog().get(3));
            assertEquals(2, e.feeds().source(B).pending());
            long size = e.feeds().source(A).ledgerSize();
            assertFalse(e.onMeRelease(release(A, 3, 7).add(1, 3, 1, 0, 1).add(3, 3, 1, 0, 1), NOW));
            assertEquals(2, e.orders().backlog().size());
            assertEquals(size, e.feeds().source(A).ledgerSize());
            assertEquals(2, e.feeds().source(A).lastAppliedJournalSeq());
            assertEquals(FeedHaltReason.SOURCE_SCHEMA, e.feeds().source(A).haltReason());
            assertFalse(e.feeds().source(B).latched());
        }
    }

    @Test
    public void aRefusalEchoesTheSourceTradeIdInsteadOfTheNextGlobalSettlementId() {
        OrderRig r = ready();
        orders(r, 1, 11);
        orders(r, 2, 13);
        assertTrue(trade(r.engine, A, 1, 1, 11));
        r.markNow();
        assertFalse(r.engine.onMeTrade(2, 2, 1, 2, 101, 13, 102, 14, Long.MAX_VALUE, 2 * ONE,
                true, NOW, 3, 4, B, NOW));
        var refusal = r.first(CoreEngineEvent.SettleRejected.class);
        assertEquals(com.openexchange.core.domain.SettleRejectReason.NOTIONAL_OVERFLOW, refusal.reason());
        assertEquals(1, refusal.tradeId());
        assertEquals(1, r.engine.getLastAppliedTradeId());
        assertEquals(0, r.engine.feeds().source(B).sourceTradeId());
    }

    @Test
    public void foreignOrderCannotMoveMoneyOrApplyOnAnotherSourcesMarket() {
        OrderRig r = ready();
        orders(r, 1, 11);
        assertFalse(trade(r.engine, B, 2, 1, 11)); // correct target, wrong order
        assertEquals(0, r.engine.getLastAppliedTradeId());
        assertEquals(2 * PX, r.engine.account(11).locked(0));
        assertEquals(1, r.engine.feeds().source(B).lastAppliedJournalSeq());
        assertTrue(r.engine.feeds().source(B).latched());
        assertFalse(trade(r.engine, B, 1, 1, 11)); // wrong target, correct order
        CoreEngine restored = restore(image(r.engine));
        assertTrue(trade(restored, A, 1, 1, 11));
        restored.applyFeedLatchClear(3, FeedHaltReason.SOURCE_SCHEMA, 2, A, NOW);
        assertTrue(restored.feeds().source(B).latched());
        restored.applyFeedLatchClear(3, FeedHaltReason.SOURCE_SCHEMA, 2, B, NOW);
        assertFalse(restored.feeds().latched());
        assertEquals(2, restored.getLastAppliedTradeId());
        assertEquals(1, restored.feeds().source(B).sourceTradeId());
        assertArrayEquals(image(restored), image(restore(image(restored))));
    }

    @Test
    public void globalGateKeepsEveryCapacityAndGapHolderAcrossRestore() {
        CoreEngine e = ready().engine;
        assertTrue(e.onMeRelease(release(A, 2, 8), NOW));
        assertTrue(e.onMeRelease(release(B, 2, 9), NOW));
        open(e);
        assertFalse(e.gate().admits(1));
        e = restore(image(e));
        assertTrue(e.onMeRelease(release(A, 3, 5), NOW));
        assertFalse(e.gate().admits(1));
        assertTrue(e.onMeRelease(release(B, 3, 5), NOW));
        assertTrue(e.gate().admits(1));
        assertFalse(e.onMeRelease(release(A, 5, 0), NOW));
        assertFalse(e.onMeRelease(release(B, 5, 0), NOW));
        e = restore(image(e));
        assertTrue(e.onMeRelease(release(A, 4, 0), NOW));
        assertFalse(e.gate().admits(1));
        assertTrue(e.onMeRelease(release(B, 4, 0), NOW));
        assertTrue(e.gate().admits(1));
        e.verifyRestoredInvariants();
    }

    @Test
    public void rejectsMissingSwappedAndCorruptSourceRecords() {
        byte[] original = image(ready().engine);
        for (short section : new short[] {BalanceSnapshotCodec.SECTION_FEED_STATE, BalanceSnapshotCodec.SECTION_FEED_HALTS}) {
            int start = BalanceSnapshotCodec.UNIT_OFFSET + 1 + 4;
            UnsafeBuffer b = new UnsafeBuffer(original);
            while (b.getShort(start) != section) {
                start += 6 + b.getInt(start + 2);
            }
            for (int offset : new int[] {6, 10, section == 10 ? 42 : 18}) {
                byte[] bad = original.clone();
                new UnsafeBuffer(bad).putInt(start + offset, -1);
                assertThrows(IllegalStateException.class, () -> restore(bad));
            }
        }
    }

    @Test
    public void v13GenesisPersistsEveryMarketEpochAndTheReportStillFitsOneFragment() {
        CoreConfigCommand c = routed(64);
        Collections.reverse(Arrays.asList(c.markets));
        ExpandableArrayBuffer bytes = new ExpandableArrayBuffer();
        CoreConfigEncoder config = new CoreConfigEncoder().wrapAndApplyHeader(bytes, 0, new MessageHeaderEncoder())
                .configVersion(1).behaviorVersion(6).genesisId(c.genesisId).maxWireVersion(13);
        var markets = config.marketsCount(c.markets.length);
        for (var m : c.markets) {
            markets.next().marketId(m.marketId()).symbol(m.symbol()).baseAssetId(m.baseAssetId())
                    .quoteAssetId(m.quoteAssetId()).tickSize(m.tickSize()).lotSize(m.lotSize())
                    .minPrice(m.minPrice()).maxPrice(m.maxPrice()).meEpoch(m.meEpoch());
        }
        var assets = config.assetsCount(c.assets.length);
        for (var asset : c.assets) {
            assets.next().assetId(asset.assetId()).code(asset.code()).scale((short) 8);
        }
        CoreEngine engine = new CoreEngine(TestClusterTime.US);
        engine.setEventSink(new RecordingCoreSink());
        CoreSbeDemuxer demux = new CoreSbeDemuxer(engine);
        demux.dispatchTrusted(bytes, 0, 8 + config.encodedLength() - 1, NOW);
        assertFalse(engine.configured());
        demux.dispatchTrusted(bytes, 0, 8 + config.encodedLength(), NOW);
        assertTrue(engine.feeds().routed());
        assertEquals(DUPLICATE, engine.coreConfig().decide(routed(64)));
        engine.setEventSink(new CoreEventPublisher((buf, offset, length, channel, routing) -> {
            assertEquals(7947, length);
            bytes.putBytes(0, buf, offset, length);
        }, () -> true));
        engine.requestCoreConfig(80);
        MessageHeaderDecoder header = new MessageHeaderDecoder();
        var report = new CoreConfigReportDecoder().wrapAndApplyHeader(bytes, 0, header);
        assertEquals(13, header.version());
        assertEquals(6, report.behaviorVersion());
        int i = 0;
        for (var row : report.markets()) {
            assertEquals(++i, row.marketId());
            assertEquals(i % 2 == 0 ? B : A, row.meEpoch());
        }
        assertEquals(64, i);
        assertEquals(64, report.assets().count());
    }

    @Test
    public void bridgeRegistrationIsSourceScopedAndAMixedBatchCannotApplyItsFirstEntry() {
        OrderRig r = new OrderRig(routed(4));
        CoreSbeDemuxer demux = new CoreSbeDemuxer(r.engine);
        var buf = new ExpandableArrayBuffer();
        var header = new MessageHeaderEncoder();
        r.engine.sessions().open(42, ClusterPrincipal.anyUser(ClusterSessionClass.BRIDGE, 1).encode());
        var register = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, header)
                .sessionClass(SessionClass.BRIDGE).readerKind((short) 0)
                .resumable(BoolFlag.TRUE).identity(42).sourceEpoch(0);
        register.channels().clear().acks(true);
        demux.dispatch(42, buf, 0, 8 + register.encodedLength(), NOW);
        assertFalse(r.engine.sessions().get(42).isRegistered());
        register.sourceEpoch(A);
        demux.dispatch(42, buf, 0, 8 + register.encodedLength(), NOW);
        assertTrue(r.engine.sessions().get(42).isRegistered());
        register.sourceEpoch(B);
        demux.dispatch(42, buf, 0, 8 + register.encodedLength(), NOW);
        assertEquals(A, r.engine.sessions().get(42).sourceEpoch());
        var query = new QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(1).meEpoch(A);
        demux.dispatch(42, buf, 0, 8 + query.encodedLength(), NOW);
        assertEquals(0, ((CoreEngineEvent.FeedPositionReport) r.sink.events().getLast()).meEpoch());
        query.meEpoch(B);
        demux.dispatch(42, buf, 0, 8 + query.encodedLength(), NOW);
        assertTrue(r.sink.events().getLast() instanceof CoreEngineEvent.OrderReject);
        var fresh = new MeEngineConfigEncoder().wrapAndApplyHeader(buf, 0, header).egressSeq(1).journalSeq(1).meEpoch(B)
                .configVersion(1).behaviorVersion(2).ledgerCapacity(10).maxWireVersion(13).decision(ConfigDecision.FRESH);
        demux.dispatch(42, buf, 0, 8 + fresh.encodedLength(), NOW);
        assertEquals(0, r.engine.feeds().source(B).boundMeEpoch());
        fresh.meEpoch(A);
        demux.dispatch(42, buf, 0, 8 + fresh.encodedLength(), NOW);
        assertEquals(A, r.engine.feeds().source(A).boundMeEpoch());
        assertTrue(bind(r.engine, B));
        assertTrue(r.engine.sessions().get(42).isRegistered());
        open(r.engine);
        orders(r, 1, 11);
        var batch = new MeJournalTradeBatchEncoder().wrapAndApplyHeader(buf, 0, header);
        var group = batch.tradesCount(2);
        for (long epoch : new long[] {A, B}) {
            group.next().meEpoch(epoch).journalSeq(2).egressSeq(10).tradeId(1).marketId(1)
                    .takerOrderId(101).makerOrderId(102).takerUserId(11).makerUserId(12)
                    .takerOmsOrderId(1).makerOmsOrderId(2).takerIsBuy(BoolFlag.TRUE).price(PX).quantity(ONE);
        }
        demux.dispatch(42, buf, 0, 8 + batch.encodedLength(), NOW);
        assertEquals(1, r.engine.feeds().source(A).lastAppliedJournalSeq());
        assertEquals(1, r.engine.feeds().source(B).lastAppliedJournalSeq());
        assertEquals(0, r.engine.getLastAppliedTradeId());
        assertFalse(r.engine.feeds().latched());
        assertArrayEquals(image(r.engine), image(restore(image(r.engine))));
    }

    private static List<byte[]> dispatchFrames(CoreEngine engine) {
        List<byte[]> frames = new ArrayList<>();
        engine.setEventSink(new CoreEventPublisher((buf, offset, length, channel, routing) -> {
            if (channel == CoreEventPublisher.CH_DISPATCH) {
                byte[] frame = new byte[length];
                buf.getBytes(offset, frame);
                frames.add(frame);
            }
        }, () -> false, CoreEventPublisher.LiveBalanceTap.NONE, engine.configReport()));
        return frames;
    }

    @Test
    public void publisherRefusesMissingDispatchTargetsWithoutEmittingAnything() {
        CoreEngine engine = ready().engine;
        List<byte[]> frames = dispatchFrames(engine);
        for (int invalid : new int[] {0, 5}) {
            assertThrows(IllegalStateException.class, () -> engine.eventSink().onMeDispatch(
                    1L, 10L, 3L, com.openexchange.core.domain.DispatchKind.RELEASE_ID, 0L, 0L,
                    0L, invalid, 0, 0, 0L, 0L, 0L, 0));
        }
        assertTrue(frames.isEmpty());
    }

    @Test
    public void globalDispatchSequenceAndReleaseTargetsSurvivePendingReplay() {
        OrderRig r = ready();
        List<byte[]> live = dispatchFrames(r.engine);
        orders(r, 1, 11);
        orders(r, 2, 13);
        assertEquals(4, live.size());
        assertTrue(trade(r.engine, A, 1, 1, 11));
        assertEquals(6, live.size());
        long seq = 0;
        for (byte[] frame : live) {
            var header = new MessageHeaderDecoder();
            var d = new MeDispatchDecoder().wrapAndApplyHeader(new UnsafeBuffer(frame), 0, header);
            assertEquals(13, header.version());
            assertEquals(++seq, d.dispatchSeq());
            assertEquals(seq == 3 || seq == 4 ? B : A, d.meEpoch());
            assertEquals(seq > 4 ? DispatchKind.RELEASE_ID : DispatchKind.CREATE, d.kind());
        }
        CoreEngine restored = restore(image(r.engine));
        List<byte[]> replay = dispatchFrames(restored);
        restored.orders().applyRequestPendingDispatch(10, 0, 10);
        assertEquals(5, replay.size());
        var end = new PendingDispatchEndDecoder().wrapAndApplyHeader(new UnsafeBuffer(replay.getLast()), 0, new MessageHeaderDecoder());
        assertEquals(4, end.count());
        assertEquals(6, end.headDispatchSeq());
        for (int i = 0; i < end.count(); i++) {
            assertArrayEquals(live.get(i + 2), replay.get(i));
        }
    }

    @Test
    public void quotesOutcomesAndLiveOrderReleasesStayWithTheirSource() {
        OrderRig r = ready();
        r.orders.applyMarketTick(1, 7, PX - ONE, PX, 0, 0, B, NOW);
        assertEquals(0, r.orders.market(1).bookVersion);
        r.orders.applyMarketTick(1, 7, PX - ONE, PX, 0, 0, A, NOW);
        assertEquals(7, r.orders.market(1).bookVersion);
        r.deposit(11, 0, PX * 2);
        r.create(r.limit(11, 1, 0, PX, ONE));
        List<byte[]> live = dispatchFrames(r.engine);
        assertFalse(r.engine.onMeOutcome(2, 2, 1, 0, 11, 1, 0, 0, 0, 0,
                2, 0, 0, 101, 0, false, NOW, B, NOW));
        assertEquals(1, r.engine.feeds().source(A).pending());
        assertTrue(r.engine.onMeOutcome(2, 2, 1, 0, 11, 1, 0, 0, 0, 0,
                1, 0, 0, 101, 0, false, NOW, A, NOW));
        assertEquals(0, r.engine.feeds().source(A).pending());
        assertEquals(1, live.size());
        var d = new MeDispatchDecoder().wrapAndApplyHeader(new UnsafeBuffer(live.getFirst()), 0, new MessageHeaderDecoder());
        assertEquals(DispatchKind.RELEASE_ID, d.kind());
        assertEquals(ReleaseScope.UP_TO, d.releaseScope());
        assertEquals(1, d.marketId());
        assertEquals(A, d.meEpoch());
        CoreEngine restored = restore(image(r.engine));
        List<byte[]> replay = dispatchFrames(restored);
        restored.orders().applyRequestPendingDispatch(1, 0, 10);
        assertArrayEquals(live.getFirst(), replay.getFirst());
    }

    @Test
    public void scopeIsMandatoryOnlyAfterRoutedAdoptionAndCannotDefaultToAnotherEpoch() {
        CoreEngine engine = new CoreEngine(TestClusterTime.US);
        var sink = new RecordingCoreSink();
        engine.setEventSink(sink);
        var demux = new CoreSbeDemuxer(engine);
        var buf = new ExpandableArrayBuffer();
        var header = new MessageHeaderEncoder();
        var query = new QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, header).meEpoch(0);
        demux.dispatchTrusted(buf, 0, 8 + query.encodedLength(), NOW);
        assertEquals(0, ((CoreEngineEvent.FeedPositionReport) sink.events().getLast()).meEpoch());
        engine.applyCoreConfig(routed(4), NOW);
        assertTrue(bind(engine, A));
        assertTrue(bind(engine, B));
        assertTrue(engine.onMeRelease(release(A, 2, 0), NOW));
        for (long epoch : new long[] {0, -1, 123, A, B}) {
            query.meEpoch(epoch);
            demux.dispatchTrusted(buf, 0, 8 + query.encodedLength(), NOW);
            if (epoch != A && epoch != B) {
                assertTrue(sink.events().getLast() instanceof CoreEngineEvent.OrderReject);
            } else {
                var reply = (CoreEngineEvent.FeedPositionReport) sink.events().getLast();
                assertEquals(epoch, reply.meEpoch());
                assertEquals(epoch == A ? 2 : 1, reply.lastAppliedJournalSeq());
            }
        }
        var legacy = new com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder().wrapAndApplyHeader(
                buf, 0, new com.openexchange.core.infrastructure.generated.MessageHeaderEncoder());
        demux.dispatchTrusted(buf, 0, 8 + legacy.encodedLength(), NOW);
        assertTrue(sink.events().getLast() instanceof CoreEngineEvent.OrderReject);
    }
}
