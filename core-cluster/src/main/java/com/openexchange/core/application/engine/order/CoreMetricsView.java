// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.application.engine.gate.OrderEntryGate;

/**
 * The read-only longs (feed + order) the {@code OrderEngineMetrics} registrar exports. Every method
 * reads a plain value the service thread maintains at each transition (1.6), after the {@code CoreNodeMetrics} volatile
 * acquire of the scrape; none walks the backlog, the index or the order store.
 */
public final class CoreMetricsView {

    private final CoreEngine engine;

    public CoreMetricsView(final CoreEngine engine) {
        this.engine = engine;
    }

    private OrderEngine o() {
        return engine.orders();
    }

    // Order counters and the quarantine gauge
    public long staleOutcomes() { return o().staleOutcomeCount(); }
    public long redundantOutcomes() { return o().redundantOutcomeCount(); }
    public long staleTerminals() { return o().staleTerminalCount(); }
    public long implicitAcks() { return o().implicitAckCount(); }
    public long conflicts() { return o().conflictCount(); }
    public long cancelRefused() { return o().cancelRefusedCount(); }
    public long replaceSlow() { return o().replaceSlowCount(); }
    public long tradeGaps() { return o().tradeGapCount(); }
    public long faults() { return o().orderFaultCount(); }
    public long legRegressions() { return o().legRegressionCount(); }
    public long quarantinedLive() { return o().quarantinedLive(); }

    // Feed
    public long feedDuplicateUnverified() { return engine.feeds().sum(FeedState::duplicateUnverifiedCount); }
    public long feedDuplicateMismatch() { return engine.feeds().sum(FeedState::duplicateMismatchCount); }
    public long feedCursor() { return engine.feed().lastAppliedJournalSeq(); }
    public long feedBoundEpoch() { return engine.feed().boundMeEpoch(); }
    public long feedLatchReason() { return engine.feeds().firstLatchReason(); }
    public long gateReasonsGlobal() { return engine.gate().reasons(OrderEntryGate.GLOBAL); }
    public long feedLanesBehind() { return engine.feed().lanesBehind(); }
    public long feedLaneOverflow() { return engine.feed().feedLaneOverflowCount(); }

    // (the counters)
    public long feedDuplicateTotal() { return engine.feeds().sum(FeedState::duplicateTotal); }
    public long feedHaltApplied() { return engine.feeds().sum(FeedState::haltAppliedCount); }
    public long feedHaltStale() { return engine.feeds().sum(FeedState::haltStaleCount); }
    public long feedHaltDuplicate() { return engine.feeds().sum(FeedState::haltDuplicateCount); }
    public long feedLatchAutoClear() { return engine.feeds().sum(FeedState::latchAutoClearCount); }
    public long feedGapRejects() { return engine.feeds().sum(FeedState::gapCount); }
    public long gateAutoReopen() { return engine.feeds().sum(FeedState::gateAutoReopenCount); }
    public long feedLaneHalts() { return engine.feeds().sum(FeedState::laneHaltCount); }
    public long feedHaltTableOverflow() { return engine.feeds().sum(f -> f.haltOverflow() ? 1L : 0L); }
    /** Registered live sessions of {@code cls} in the replicated session table. */
    public long sessionsRegistered(final com.openexchange.core.infrastructure.generated.SessionClass cls) {
        return engine.sessions().registeredCount(cls);
    }

    // Counters
    public long releaseMintedUpTo() { return o().releaseMintedUpToCount(); }
    public long releaseMintedOrder() { return o().releaseMintedOrderCount(); }
    public long releaseSuperseded() { return o().releaseSupersededCount(); }
    public long releaseConfirmed() { return o().releaseConfirmedCount(); }
    public long releaseConfirmStale() { return o().releaseConfirmStaleCount(); }
    public long releaseAbandoned() { return o().releaseAbandonedCount(); }
    public long releaseSkipped() { return o().releaseSkippedCount(); }
    public long legLive() { return o().legLiveCount(); }
    public long legLiveDuplicate() { return o().legLiveDuplicateCount(); }
    public long orphanCancels() { return o().orphanCancelCount(); }
    public long parked() { return o().parkedCount(); }
    public long releasedLate() { return o().releasedLateCount(); }
    public long meInvalid() { return o().meInvalidCount(); }
    public long meReleaseEarly() { return o().meReleaseEarlyCount(); }
    public long meAmendMismatch() { return o().meAmendMismatchCount(); }
    public long capacityWhileOpen() { return o().capacityWhileOpenCount(); }
    public long capacityOutcomes() { return o().capacityOutcomeCount(); }
    public long meLinkMismatch() { return o().meLinkMismatchCount(); }
    public long meLedgerSizeClamped() { return o().meLedgerSizeClampedCount(); }
    public long lateApplyOnDeadOrder() { return o().lateApplyOnDeadOrderCount(); }
    public long legZeroRefused() { return o().legZeroRefusedCount(); }
    public long fillUnknownOrder() { return o().fillUnknownOrderCount(); }
    public long terminalWithPendingCreate() { return o().terminalWithPendingCreateCount(); }

    // Gauges
    public long meLedgerSize() { return o().meLedgerSize(); }
    public long meLedgerCapacity() { return engine.feeds().sum(FeedState::meLedgerCapacity); }
    public long pendingCommands() { return o().pendingCommands(); }
    public long capacityEstimate() { return o().meLedgerSize() + o().pendingCommands(); }
    public long backlog() { return o().backlogRelease() + o().backlogOrphan() + o().backlogParked(); }
    public long backlogParked() { return o().backlogParked(); }
    public long backlogOldestSeq() { return o().oldestReleaseSeq(); }
    public long capacityParked() { return o().capacityParked(); }
    public long pendingOldestSeq() { return o().pendingOldestSeq(); }
    public long coreBehaviorVersion() { return engine.coreConfig().behaviorVersion(); }

    // Tick counters and the per-market quote the core holds. Plain reads of node-local counters and of
    // MarketRisk fields the service thread maintains (marketId 1..marketCount; slot 0 is unused).
    public long ticksApplied() { return o().tickAppliedCount(); }
    public long ticksStale() { return o().staleTicks(); }
    public long ticksInvalid() { return o().invalidTickCount(); }
    public long ticksEpochDrop() { return engine.feeds().sum(FeedState::tickEpochDropCount); }
    public long ticksUnbound() { return engine.feeds().sum(FeedState::tickUnboundCount); }
    public int routedMarketCount() { return engine.feeds().routed() ? marketCount() : 0; }
    public long marketFeedCursor(int market) { return engine.feeds().market(market).lastAppliedJournalSeq(); }
    public long marketFeedHalt(int market) { return engine.feeds().market(market).haltReason().code(); }
    public long marketFeedBound(int market) { return engine.feeds().market(market).boundMeEpoch() == 0 ? 0 : 1; }
    public long marketCapacityHigh(int market) { return engine.feeds().market(market).capacityHigh() ? 1 : 0; }
    public int marketCount() { return engine.configured() ? engine.coreConfig().marketSlots() - 1 : 0; }
    public long marketBookVersion(final int marketId) { return o().market(marketId).bookVersion; }
    public long marketBestBid(final int marketId) { return o().market(marketId).bestBid; }
    public long marketBestAsk(final int marketId) { return o().market(marketId).bestAsk; }
    public long marketLastTradeId(final int marketId) { return o().market(marketId).lastTradeId; }
    /**
     * The market's last tick in epoch ms of cluster time, floored from the bound unit (microseconds). 0
     * before the bind: the unit binds before any snapshot is loaded or entry applied, so no tick exists then.
     */
    public long marketTickClusterMs(final int marketId) {
        final com.openexchange.cluster.time.ClusterTime time = engine.clusterTime();
        return time == null ? 0L : time.toMillis(o().market(marketId).lastTickTs);
    }
}
