// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.infrastructure.generated.BalanceSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateBatchEncoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateEncoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.FeedHaltReason;
import com.openexchange.core.infrastructure.generated.FeedPositionReportEncoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotBatchEncoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEntryEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Drives {@link CoreDump.SnapshotCollector} with hand-built SBE egress and pins the JSON contract
 * the money-check tool consumes. This is the core-mode proof we can make without a live cluster
 * (the core nodes carry no meaningful state in the dev box): it exercises decode, per-(user,asset)
 * dedup, the correlationId-gated terminators, and the exact stdout shape.
 */
public class CoreDumpTest {

    private final MessageHeaderEncoder header = new MessageHeaderEncoder();
    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[1024]);

    private void feedBalance(CoreDump.SnapshotCollector c, long userId, int assetId, long avail, long locked) {
        BalanceUpdateEncoder e = new BalanceUpdateEncoder();
        e.wrapAndApplyHeader(buf, 0, header).userId(userId).assetId(assetId).available(avail).locked(locked);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), null);
    }

    private void feedBalanceEnd(CoreDump.SnapshotCollector c, long corr, int count) {
        BalanceSnapshotEndEncoder e = new BalanceSnapshotEndEncoder();
        e.wrapAndApplyHeader(buf, 0, header).correlationId(corr).entryCount(count);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), null);
    }

    private void feedHold(CoreDump.SnapshotCollector c, long orderId, long userId, int assetId, long remaining) {
        HoldSnapshotEntryEncoder e = new HoldSnapshotEntryEncoder();
        e.wrapAndApplyHeader(buf, 0, header).orderId(orderId).userId(userId).assetId(assetId).remaining(remaining);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), null);
    }

    private void feedHoldEnd(CoreDump.SnapshotCollector c, long corr, int count) {
        HoldSnapshotEndEncoder e = new HoldSnapshotEndEncoder();
        e.wrapAndApplyHeader(buf, 0, header).correlationId(corr).entryCount(count);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), null);
    }

    private void feedPosition(CoreDump.SnapshotCollector c, long corr, long consume, long lastTrade) {
        FeedPositionReportEncoder e = new FeedPositionReportEncoder();
        e.wrapAndApplyHeader(buf, 0, header).correlationId(corr).consumePosition(consume).lastAppliedTradeId(lastTrade)
                .journalEnabled(BoolFlag.FALSE).meEpoch(0).lastAppliedJournalSeq(0)
                .feedHalted(BoolFlag.FALSE).haltReason(FeedHaltReason.NONE);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength(), null);
    }

    @Test
    public void collectsBalancesHoldsAndPositionIntoTheExpectedJson() {
        CoreDump.SnapshotCollector c = new CoreDump.SnapshotCollector();

        feedBalance(c, 900001L, 0, 900L, 100L);
        feedBalance(c, 900001L, 1, 50L, 0L);
        feedBalance(c, 900002L, 0, 1000L, 0L);
        assertFalse("not complete before any terminator", c.complete());
        feedBalanceEnd(c, c.balanceCorr, 3);

        feedHold(c, 111L, 900001L, 0, 100L);
        assertFalse("not complete before the hold + position terminators", c.complete());
        feedHoldEnd(c, c.holdCorr, 1);

        feedPosition(c, c.posCorr, 88231L, 45012L);
        assertTrue("complete once all three terminators arrive", c.complete());

        assertEquals(
                "{\"balances\":["
                        + "{\"userId\":900001,\"assetId\":0,\"available\":900,\"locked\":100},"
                        + "{\"userId\":900001,\"assetId\":1,\"available\":50,\"locked\":0},"
                        + "{\"userId\":900002,\"assetId\":0,\"available\":1000,\"locked\":0}],"
                        + "\"holds\":[{\"orderId\":111,\"userId\":900001,\"assetId\":0,\"remaining\":100}],"
                        + "\"consumePosition\":88231,\"lastAppliedTradeId\":45012}",
                c.toJson());
    }

    /**
     * v5: the core answers snapshot requests with batch chunks. The collector must decode them to the
     * same entries the single forms produce — same dedup, same terminators, same JSON.
     */
    @Test
    public void collectsBatchFormsIntoTheSameJsonAsSingles() {
        CoreDump.SnapshotCollector c = new CoreDump.SnapshotCollector();

        BalanceUpdateBatchEncoder balBatch = new BalanceUpdateBatchEncoder();
        BalanceUpdateBatchEncoder.UpdatesEncoder updates =
                balBatch.wrapAndApplyHeader(buf, 0, header).updatesCount(3);
        updates.next().userId(900001L).assetId(0).available(900L).locked(100L);
        updates.next().userId(900001L).assetId(1).available(50L).locked(0L);
        updates.next().userId(900002L).assetId(0).available(1000L).locked(0L);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + balBatch.encodedLength(), null);
        feedBalanceEnd(c, c.balanceCorr, 3);

        HoldSnapshotBatchEncoder holdBatch = new HoldSnapshotBatchEncoder();
        HoldSnapshotBatchEncoder.HoldsEncoder holds =
                holdBatch.wrapAndApplyHeader(buf, 0, header).holdsCount(1);
        holds.next().orderId(111L).userId(900001L).assetId(0).remaining(100L);
        c.onMessage(0, 0, buf, 0, MessageHeaderEncoder.ENCODED_LENGTH + holdBatch.encodedLength(), null);
        feedHoldEnd(c, c.holdCorr, 1);

        feedPosition(c, c.posCorr, 88231L, 45012L);
        assertTrue(c.complete());

        assertEquals(
                "{\"balances\":["
                        + "{\"userId\":900001,\"assetId\":0,\"available\":900,\"locked\":100},"
                        + "{\"userId\":900001,\"assetId\":1,\"available\":50,\"locked\":0},"
                        + "{\"userId\":900002,\"assetId\":0,\"available\":1000,\"locked\":0}],"
                        + "\"holds\":[{\"orderId\":111,\"userId\":900001,\"assetId\":0,\"remaining\":100}],"
                        + "\"consumePosition\":88231,\"lastAppliedTradeId\":45012}",
                c.toJson());
    }

    @Test
    public void dedupsRepeatedBalanceForSameUserAssetLastWriteWins() {
        CoreDump.SnapshotCollector c = new CoreDump.SnapshotCollector();
        feedBalance(c, 900001L, 0, 900L, 100L);
        feedBalance(c, 900001L, 0, 800L, 200L); // e.g. a live settle update mid-snapshot
        feedBalanceEnd(c, c.balanceCorr, 1);
        feedHoldEnd(c, c.holdCorr, 0);
        feedPosition(c, c.posCorr, 1L, 2L);

        assertEquals(
                "{\"balances\":[{\"userId\":900001,\"assetId\":0,\"available\":800,\"locked\":200}],"
                        + "\"holds\":[],\"consumePosition\":1,\"lastAppliedTradeId\":2}",
                c.toJson());
    }

    @Test
    public void fullWidthAccountIdsCannotCollideInALedgerDump() {
        var c = new CoreDump.SnapshotCollector();
        feedBalance(c, 1, 0, 7, 0);
        feedBalance(c, 1 + (1L << 44), 0, 9, 0);
        feedPosition(c, c.posCorr, 1, 1);
        assertTrue(c.toJson().contains("\"available\":7"));
        assertTrue(c.toJson().contains("\"available\":9"));
    }

    @Test
    public void routedToolQueriesUseTheActualWireAndRequireEveryRequestedSource() {
        var epochs = FeedPositions.parse(new String[] {"--me-epochs", "7200,3200"}, 0);
        var c = new CoreDump.SnapshotCollector(epochs);
        var engine = new CoreEngine(ClusterTime.of(java.util.concurrent.TimeUnit.MICROSECONDS));
        engine.setEventSink(new CoreEventPublisher((b, off, len, channel, route) ->
                c.onMessage(1, 1, b, off, len, null), () -> true));
        var config = new CoreConfigCommand();
        config.configVersion = 1;
        config.behaviorVersion = 6;
        config.genesisId = 12;
        config.maxWireVersion = 13;
        config.assets = new AssetDef[] {new AssetDef(0, "A", 8), new AssetDef(1, "B", 8)};
        config.markets = new MarketDef[] {
                new MarketDef(1, "B-A", 1, 0, 1, 1, 10, 100_000_000, 7200),
                new MarketDef(2, "A-B", 0, 1, 1, 1, 10, 100_000_000, 3200)};
        engine.applyCoreConfig(config, 1);
        assertTrue(engine.onMeEngineConfig(123, 1, 7200, 1, 2, 10, 13,
                com.openexchange.core.domain.ConfigDecision.FRESH, 2, id -> org.junit.Assert.fail()));
        engine.setMoneyJournalEnabled(true);
        engine.sessions().open(42, ClusterPrincipal.anyUser(ClusterSessionClass.TOOL, 1).encode());
        var demux = new CoreSbeDemuxer(engine);
        feedBalanceEnd(c, c.balanceCorr, 0);
        feedHoldEnd(c, c.holdCorr, 0);
        for (int i : new int[] {1, 1, 0}) {
            assertFalse(c.complete());
            demux.dispatch(42, buf, 0, c.positions.encode(buf, i), 3);
        }
        assertTrue(c.complete());
        assertTrue(c.positions.confirms(true));
        assertFalse(c.positions.confirms(false));
        assertEquals("{\"balances\":[],\"holds\":[],\"sources\":["
                + "{\"meEpoch\":7200,\"boundMeEpoch\":7200,\"consumePosition\":123,"
                + "\"lastAppliedTradeId\":0,\"lastAppliedJournalSeq\":1},"
                + "{\"meEpoch\":3200,\"boundMeEpoch\":0,\"consumePosition\":0,"
                + "\"lastAppliedTradeId\":0,\"lastAppliedJournalSeq\":0}]}", c.toJson());

        for (long epoch : new long[] {0, 999}) {
            var check = new FeedPositions(new long[] {epoch});
            engine.setEventSink(new CoreEventPublisher((b, off, len, channel, route) ->
                    check.accept(b, off, len), () -> true));
            demux.dispatch(42, buf, 0, check.encode(buf, 0), 4);
            org.junit.Assert.assertThrows(IllegalStateException.class, check::complete);
        }
    }

    @Test
    public void sourceListsRequireDistinctPositiveEpochsForBothCommands() {
        org.junit.Assert.assertArrayEquals(new long[] {0}, FeedPositions.parse(new String[] {"on"}, 1));
        org.junit.Assert.assertArrayEquals(new long[] {3, 2},
                FeedPositions.parse(new String[] {"off", "--me-epochs", "3,2"}, 1));
        for (String bad : new String[] {"", "0", "-1", "1,", "1,2,1", "1,abc"}) {
            org.junit.Assert.assertThrows(IllegalArgumentException.class,
                    () -> FeedPositions.parse(new String[] {"--me-epochs", bad}, 0));
        }
    }

    @Test
    public void terminatorsWithForeignCorrelationIdsDoNotComplete() {
        CoreDump.SnapshotCollector c = new CoreDump.SnapshotCollector();
        feedBalanceEnd(c, c.balanceCorr + 1, 0); // someone else's snapshot terminator
        feedHoldEnd(c, c.holdCorr + 1, 0);
        feedPosition(c, c.posCorr + 1, 1L, 2L);
        assertFalse("foreign correlationIds must not satisfy completion", c.complete());

        feedBalanceEnd(c, c.balanceCorr, 0);
        feedHoldEnd(c, c.holdCorr, 0);
        feedPosition(c, c.posCorr, 1L, 2L);
        assertTrue(c.complete());
    }
}
