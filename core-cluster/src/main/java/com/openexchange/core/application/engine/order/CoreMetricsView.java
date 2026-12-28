// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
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
    public long tradeUnbound(final int row) { return o().tradeUnboundCount(row); }
    public long faults() { return o().orderFaultCount(); }
    public long wronglyLateOrders() { return o().matchClock().wronglyLate(); }
    public long immediateWithoutLimit() { return o().immediateWithoutLimitCount(); }
    /** The bounds of the match engine's clock against this core's; null when nothing was answered in the last window. */
    public MatchClock.Bounds matchClockAhead() { return o().matchClock().lastWindow(); }
    public long legRegressions() { return o().legRegressionCount(); }
    public long quarantinedLive() { return o().quarantinedLive(); }
    public long quarantineExits(final OrderEngine.ExitResult result) { return o().quarantineExits(result); }

    // Feed
    public long feedDuplicateUnverified() { return engine.feed().duplicateUnverifiedCount(); }
    public long feedDuplicateMismatch() { return engine.feed().duplicateMismatchCount(); }
    public long feedDuplicateMismatchLastSeq() { return engine.feed().lastDuplicateMismatchSeq(); }
    public long feedLaneRefused() { return engine.feed().laneRefusedCount(); }
    public long feedCursor() { return engine.feed().lastAppliedJournalSeq(); }
    public long feedBoundEpoch() { return engine.feed().boundMeEpoch(); }
    public long feedLatchReason() { return engine.feed().haltReason().code(); }
    public long gateReasonsGlobal() { return engine.gate().reasons(OrderEntryGate.GLOBAL); }
    public long feedLanesBehind() { return engine.feed().lanesBehind(); }
    public long feedLaneOverflow() { return engine.feed().feedLaneOverflowCount(); }

    // (the counters)
    public long feedDuplicateTotal() { return engine.feed().duplicateTotal(); }
    public long feedHaltApplied() { return engine.feed().haltAppliedCount(); }
    public long feedHaltStale() { return engine.feed().haltStaleCount(); }
    public long feedHaltDuplicate() { return engine.feed().haltDuplicateCount(); }
    public long feedLatchAutoClear() { return engine.feed().latchAutoClearCount(); }
    public long feedGapRejects() { return engine.feed().gapCount(); }
    public long gateAutoReopen() { return engine.feed().gateAutoReopenCount(); }
    public long feedLaneHalts() { return engine.feed().laneHaltCount(); }
    public long feedHaltTableOverflow() { return engine.feed().haltOverflow() ? 1L : 0L; }
    /** Registered live sessions of {@code cls} in the replicated session table. */
    public long sessionsRegistered(final com.openexchange.core.infrastructure.generated.SessionClass cls) {
        return engine.sessions().registeredCount(cls);
    }

    // The start check: replicated state, and what this node dropped or refused
    public long startChecksOpen() { return engine.startCheck().openChecks(); }
    public long startCheckOpenParts() { return engine.startCheck().openParts(); }
    public long startCheckOlderParts() { return engine.startCheck().olderParts(); }
    public long startChecksDropped() { return engine.startCheck().checksDropped() ? 1L : 0L; }
    public long startCheckReports(final com.openexchange.core.application.engine.startcheck.StartCheck.Report result) {
        return engine.startCheck().reports(result);
    }
    public long startCheckPasses() { return engine.startCheck().passes(); }
    public long startCheckPassesRefused() { return engine.startCheck().passesRefused(); }
    public long depositsWait() {
        final com.openexchange.core.domain.RejectReason why = engine.startCheck().depositWait();
        return why == null ? 0L : why == com.openexchange.core.domain.RejectReason.START_CHECK ? 1L : 2L;
    }
    public long coreBehindCause() { return engine.startCheck().behindCause().code(); }
    public long feedMarketMismatch() { return engine.feed().marketMismatchCount(); }
    public long feedCoreBehindRefused() { return engine.feed().coreBehindCount(); }
    public long skippedIdRanges() { return engine.startCheck().rangeCount() + engine.startCheck().rangesDropped(); }
    public long skippedIdRangesForgotten() { return engine.startCheck().rangesDropped(); }

    // The hold and the seal of the exchange
    public long exchangeHoldState() { return engine.hold().state().code(); }
    public long exchangeHoldMissing() { return Math.max(0, engine.heldMissing()); }
    public long exchangeHoldRefused() { return engine.hold().refusedCount(); }
    public long exchangeSealDropped() { return engine.hold().droppedCount(); }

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
    public long terminalWithPendingCreate() { return o().terminalWithPendingCreateCount(); }

    // Gauges
    public long meLedgerSize() { return o().meLedgerSize(); }
    public long meLedgerCapacity() { return engine.feed().meLedgerCapacity(); }
    public long pendingCommands() { return o().pendingCommands(); }
    public long capacityEstimate() { return o().meLedgerSize() + o().pendingCommands(); }
    public long backlog() { return o().backlogRelease() + o().backlogOrphan() + o().backlogParked(); }
    public long backlogParked() { return o().backlogParked(); }
    public long backlogOldestSeq() { return o().oldestReleaseSeq(); }
    public long capacityParked() { return o().capacityParked(); }
    public long dispatchWithheld() { return o().dispatchWithheld(); }
    public long pendingOldestSeq() { return o().pendingOldestSeq(); }
    public long coreBehaviorVersion() { return engine.coreConfig().behaviorVersion(); }

    // Tick counters and the per-market quote the core holds. Plain reads of node-local counters and of
    // MarketRisk fields the service thread maintains (marketId 1..marketCount; slot 0 is unused).
    public long ticksApplied() { return o().tickAppliedCount(); }
    public long ticksStale() { return o().staleTicks(); }
    public long ticksInvalid() { return o().invalidTickCount(); }
    public long ticksEpochDrop() { return engine.feed().tickEpochDropCount(); }
    public long ticksUnbound() { return engine.feed().tickUnboundCount(); }
    public int marketCount() { return engine.configured() ? engine.coreConfig().marketSlots() - 1 : 0; }
    public long marketBookVersion(final int marketId) { return o().market(marketId).bookVersion; }
    /** 1 = the market's circuit breaker is tripped. */
    public long marketCircuitBreaker(final int marketId) { return o().breakerGauge(marketId); }
    /** The market gate's own reason bits, 0 = open; the GLOBAL gate has its own series. */
    public long marketGateReasons(final int marketId) { return o().gateReasonsGauge(marketId); }
    /** 1 from a reopening until the market's first trade after it. */
    public long marketStopsWaiting(final int marketId) { return o().stopsWaitGauge(marketId); }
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

    // ---- the outside price of a market ----

    /** 0 the market is off, 1 live, 2 stale, 3 no price (none received yet, or the price service has none). */
    public long marketReferenceState(final int marketId) {
        final ReferencePrice r = o().market(marketId).reference;
        if (r.mode == ReferencePrice.MODE_OFF) {
            return 0L;
        }
        return r.state != ReferencePrice.STATE_LIVE ? 3L : r.live(engine.getLastLogTime()) ? 1L : 2L;
    }

    /** The stored price, a stale one too; 0 = none. */
    public long marketReferencePrice(final int marketId) { return o().market(marketId).reference.price; }
    public long marketReferenceSources(final int marketId) { return o().market(marketId).reference.sources; }
    public long marketReferenceCandidate(final int marketId) { return o().market(marketId).reference.hasCandidate() ? 1L : 0L; }

    /** Cluster time minus the service's own time of the last accepted entry, in ms; 0 = none, or not yet passed. */
    public long marketReferenceAgeMs(final int marketId) {
        final long at = o().market(marketId).reference.priceTime;
        final com.openexchange.cluster.time.ClusterTime time = engine.clusterTime();
        return time == null || at == 0L ? 0L : time.toMillis(Math.max(0L, engine.getLastLogTime() - at));
    }

    /** The last cluster ms at which the price is live: the same on every member; 0 = no price. */
    public long marketReferenceValidUntilMs(final int marketId) {
        final com.openexchange.cluster.time.ClusterTime time = engine.clusterTime();
        return time == null ? 0L : time.toMillis(o().market(marketId).reference.validUntil);
    }

    /** The live outside price above (+) or below (-) the market's own last trade in bps; 0 without either. */
    public long marketReferenceDifferenceBps(final int marketId) {
        final MarketRisk m = o().market(marketId);
        final long own = m.lastTradePrice;
        final long outside = m.reference.price;
        return own == 0L || outside == 0L || !m.reference.live(engine.getLastLogTime()) ? 0L
                : Math.round((outside - own) * 10_000.0 / own);
    }

    // The recorded settings, as the core judges by them (on a coarser cluster unit the times are rounded down to it)
    public long marketReferenceConfigVersion(final int marketId) { return o().market(marketId).reference.configVersion; }
    public long marketReferenceSourceId(final int marketId) { return o().market(marketId).reference.sourceId; }
    public long marketReferenceMaxAgeUs(final int marketId) { return micros(o().market(marketId).reference.maxAge); }
    public long marketReferenceStepBps(final int marketId) { return o().market(marketId).reference.stepBps; }
    public long marketReferenceStepConfirm(final int marketId) { return o().market(marketId).reference.stepConfirm; }
    public long marketReferenceMaxSkewUs(final int marketId) { return micros(o().market(marketId).reference.maxSkew); }

    private long micros(final long units) {
        final com.openexchange.cluster.time.ClusterTime time = engine.clusterTime();
        return time == null ? 0L : time.toMicros(units);
    }

    /** The authenticated id of the sender the market follows; -1 = nobody. */
    public long marketReferenceFollowed(final int marketId) {
        final long followed = o().market(marketId).reference.followed;
        return followed == ReferencePrice.NOBODY ? -1L : followed;
    }

    /** 0 nobody, 1 an operator, 2 the core itself. */
    public long marketHaltedBy(final int marketId) { return o().market(marketId).haltedBy.code(); }

    public long referenceRefused(final com.openexchange.core.domain.ReferencePriceRefusal reason) {
        return engine.referencePrices().refusedCount(reason);
    }
}
