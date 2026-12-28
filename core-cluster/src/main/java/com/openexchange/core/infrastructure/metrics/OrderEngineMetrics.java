// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.metrics;

import com.openexchange.core.application.engine.order.CoreMetricsView;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.startcheck.StartCheck;

import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The order-core and feed series of a core node, registered on its
 * {@link CoreMetricsBody} by one appended {@code include} call (critic 1.2 seam 1). Every supplier reads a plain long of
 * {@link CoreMetricsView} that the service thread maintains; no supplier walks a table.
 */
public final class OrderEngineMetrics implements Consumer<CoreMetricsBody> {

    private final CoreMetricsView v;
    private final LongSupplier discardCloses;

    private OrderEngineMetrics(final CoreMetricsView view, final LongSupplier discardCloses) {
        this.v = view;
        this.discardCloses = discardCloses;
    }

    /** The registrar for {@code view}; {@code discardCloses} is the SEQ {@code discardCloseCount} summed over the queues. */
    public static OrderEngineMetrics of(final CoreMetricsView view, final LongSupplier discardCloses) {
        return new OrderEngineMetrics(view, discardCloses);
    }

    /** The registrar without an egress discard-close source (in-process tests). */
    public static OrderEngineMetrics of(final CoreMetricsView view) {
        return new OrderEngineMetrics(view, () -> 0L);
    }

    /** The {@code class} label values of {@code core_sessions} (4R.1 rule 7). */
    static final String[] SESSION_CLASS_LABELS = {"ADMIN", "TOOL", "BRIDGE", "GATEWAY", "TREASURY", "FORWARDER", "REPLICA",
        "PRICE", "PROJECTOR"};

    private static LongSupplier[] sessionSuppliers(final CoreMetricsView view) {
        final LongSupplier[] out = new LongSupplier[SESSION_CLASS_LABELS.length];
        for (int i = 0; i < out.length; i++) {
            final com.openexchange.core.infrastructure.generated.SessionClass cls =
                    com.openexchange.core.infrastructure.generated.SessionClass.valueOf(SESSION_CLASS_LABELS[i]);
            out[i] = () -> view.sessionsRegistered(cls);
        }
        return out;
    }

    /** The {@code row} label values of {@code core_trade_unbound_total}: the binding rows B1..B10. */
    static final String[] UNBOUND_ROW_LABELS = {"B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10"};

    private static LongSupplier[] unboundSuppliers(final CoreMetricsView view) {
        final LongSupplier[] out = new LongSupplier[UNBOUND_ROW_LABELS.length];
        for (int i = 0; i < out.length; i++) {
            final int row = i + 1;
            out[i] = () -> view.tradeUnbound(row);
        }
        return out;
    }

    /** The {@code result} label values of {@code core_quarantine_exits_total}, in {@link OrderEngine.ExitResult} order. */
    static final String[] EXIT_RESULT_LABELS = {"sent", "waiting", "ended", "duplicate", "refused"};

    private static LongSupplier[] exitSuppliers(final CoreMetricsView view) {
        final LongSupplier[] out = new LongSupplier[EXIT_RESULT_LABELS.length];
        for (int i = 0; i < out.length; i++) {
            final OrderEngine.ExitResult result = OrderEngine.ExitResult.valueOf(EXIT_RESULT_LABELS[i].toUpperCase(java.util.Locale.ROOT));
            out[i] = () -> view.quarantineExits(result);
        }
        return out;
    }

    /** The {@code reason} label values of {@code core_reference_price_refused_total}, in wire code order from 1. */
    static final String[] REFERENCE_REFUSAL_LABELS = java.util.Arrays.stream(
            com.openexchange.core.domain.ReferencePriceRefusal.values()).skip(1)
            .map(reason -> reason.name().toLowerCase(java.util.Locale.ROOT)).toArray(String[]::new);

    private static LongSupplier[] referenceRefusals(final CoreMetricsView view) {
        return java.util.Arrays.stream(com.openexchange.core.domain.ReferencePriceRefusal.values()).skip(1)
                .map(reason -> (LongSupplier) () -> view.referenceRefused(reason)).toArray(LongSupplier[]::new);
    }

    /** The {@code result} label values of {@code core_start_check_reports_total}, in {@link StartCheck.Report} order. */
    static final String[] REPORT_LABELS = {"taken", "money_ahead", "no_check", "not_newest", "not_the_open_ones", "invalid"};

    private static LongSupplier[] reportSuppliers(final CoreMetricsView view) {
        final LongSupplier[] out = new LongSupplier[REPORT_LABELS.length];
        for (int i = 0; i < out.length; i++) {
            final StartCheck.Report r = StartCheck.Report.valueOf(REPORT_LABELS[i].toUpperCase(java.util.Locale.ROOT));
            out[i] = () -> view.startCheckReports(r);
        }
        return out;
    }

    /** The {@code market} label values of the per-market quote gauges: marketId 1..catalog capacity. */
    static final String[] MARKET_LABELS = marketLabels();

    private static String[] marketLabels() {
        final String[] out = new String[com.openexchange.core.application.engine.config.CoreConfigStateMachine.MAX_MARKETS];
        for (int i = 0; i < out.length; i++) {
            out[i] = Integer.toString(i + 1);
        }
        return out;
    }

    private static LongSupplier[] marketSuppliers(final java.util.function.IntToLongFunction read) {
        final LongSupplier[] out = new LongSupplier[MARKET_LABELS.length];
        for (int i = 0; i < out.length; i++) {
            final int marketId = i + 1;
            out[i] = () -> read.applyAsLong(marketId);
        }
        return out;
    }

    /** Two gauges in seconds without a sample while there is nothing to say: 0 would read as equal clocks. */
    private String matchClock() {
        final com.openexchange.core.application.engine.order.MatchClock.Bounds ahead = v.matchClockAhead();
        return clockGauge("core_match_clock_ahead_min_seconds", "at least", ahead == null ? null : ahead.minUs())
                + clockGauge("core_match_clock_ahead_max_seconds", "at most", ahead == null ? null : ahead.maxUs());
    }

    private static String clockGauge(final String name, final String bound, final Long us) {
        return "# HELP " + name + " The match engine's cluster time is ahead of this core's by " + bound + " this, from the"
                + " creates answered in the last full 10 s of log time (no sample when none was; negative: behind)\n"
                + "# TYPE " + name + " gauge\n"
                + (us == null ? "" : name + ' ' + java.math.BigDecimal.valueOf(us, 6).toPlainString() + '\n');
    }

    @Override
    public void accept(final CoreMetricsBody b) {
        // Order counters and the quarantine gauge
        b.counter("core_order_stale_outcomes_total", "ME outcomes that matched no pending command (Table D U3/U7)", v::staleOutcomes)
         .counter("core_order_redundant_outcomes_total", "ME outcomes for an already learned leg (U2/U6)", v::redundantOutcomes)
         .counter("core_order_stale_terminals_total", "ME terminals that changed nothing", v::staleTerminals)
         .counter("core_order_implicit_acks_total", "Creates resolved by a trade or a terminal before their outcome", v::implicitAcks)
         .counter("core_order_conflicts_total", "CONFLICT outcomes (the order is quarantined)", v::conflicts)
         .counter("core_order_cancel_refused_total", "Cancels the ME refused (1, 4, 5, 6)", v::cancelRefused)
         .counter("core_order_replace_slow_total", "Replace windows past their observability deadline", v::replaceSlow)
         .counter("core_order_trade_gaps_total", "Trades refused for a tradeId gap", v::tradeGaps)
         .labelledCounter("core_trade_unbound_total",
                 "Trades refused before any money moved because core could not bind them to its own orders, by binding row",
                 "row", UNBOUND_ROW_LABELS, unboundSuppliers(v))
         .counter("core_wrongly_late_orders_total",
                 "Orders the match engine refused as too late (reason 19) less than 10 s after this core took them: the clocks"
                         + " of the two clusters differ", v::wronglyLateOrders)
         .counter("core_immediate_without_limit_total",
                 "Creates sent for the first time that trade now or not at all and carry no time limit (fired stops), a"
                         + " replay after a start included", v::immediateWithoutLimit)
         .text(this::matchClock)
         .counter("core_order_faults_total", "OrderFault events emitted by the order core", v::faults)
         .counter("core_order_leg_regressions_total", "Leg installs refused by the monotonicity belt", v::legRegressions)
         .gauge("core_order_quarantined", "Live quarantined core orders", v::quarantinedLive)
         .labelledCounter("core_quarantine_exits_total", "Operator exits from a quarantine, by what this node answered",
                 "result", EXIT_RESULT_LABELS, exitSuppliers(v))
        // Feed
         .counter("core_feed_duplicate_unverified_total", "Feed duplicates older than the digest window (not byte-checked)",
                 v::feedDuplicateUnverified)
         .counter("core_feed_duplicate_mismatch_total", "Feed duplicates whose content differs from the applied entry;"
                         + " replicated, so the same on every member and kept over a restart", v::feedDuplicateMismatch)
         .gauge("core_feed_duplicate_mismatch_last_seq", "journalSeq of the last feed duplicate whose content differed; 0 = none",
                 v::feedDuplicateMismatchLastSeq)
         .counter("core_feed_lane_refused_total", "Feed entries refused because their session had delivered a differing duplicate"
                 + " and has not yet proved that it knows", v::feedLaneRefused)
         .gauge("core_feed_cursor", "lastAppliedJournalSeq of the v3 feed", v::feedCursor)
         .gauge("core_feed_latch_reason", "0 when the feed is not latched, else the FeedHaltReason code", v::feedLatchReason)
         .gauge("core_order_entry_gate_reasons", "GLOBAL order-entry gate reason bitmask (0 = open)", v::gateReasonsGlobal)
         .gauge("core_feed_lanes_behind", "Registered BRIDGE lanes whose highest delivered journalSeq is below the cursor",
                 v::feedLanesBehind)
         .counter("core_feed_lane_overflow_total", "BRIDGE sessions beyond the 8-lane table", v::feedLaneOverflow)
        // (the counters and gauges)
         .counter("core_feed_duplicate_total", "Feed entries at or below the cursor that byte-matched (every second copy)",
                 v::feedDuplicateTotal)
         .counter("core_feed_halt_applied_total", "FeedHalts that wrote a lane-halt record or the latch slot",
                 v::feedHaltApplied)
         .counter("core_feed_halt_stale_total", "FeedHalts acked DUPLICATE because the cursor had passed them",
                 v::feedHaltStale)
         .counter("core_feed_halt_duplicate_total", "FeedHalts acked DUPLICATE because the core already held them",
                 v::feedHaltDuplicate)
         .counter("core_feed_latch_auto_clear_total", "Latch slots and lane-halt records cleared by their reach condition",
                 v::feedLatchAutoClear)
         .counter("core_feed_gap_rejects_total", "SettleRejected FEED_GAP emitted (an entry above cursor + 1)",
                 v::feedGapRejects)
         .counter("core_gate_auto_reopen_total", "GLOBAL order-entry gate OPENed by a GAP reach-clear (opens, not bit clears)",
                 v::gateAutoReopen)
         .gauge("core_start_checks_open", "Open checks after a leader change; order entry and withdrawals wait while above 0, deposits until the money part passed",
                 v::startChecksOpen)
         .gauge("core_start_check_open_parts", "Parts of the newest check that have not passed: 1 match, 2 money, 4 the operator's pass",
                 v::startCheckOpenParts)
         .gauge("core_start_check_older_parts", "Missing parts whose latest answer is older than this core: 1 match, 2 money",
                 v::startCheckOlderParts)
         .gauge("core_start_checks_dropped", "1 when more checks came up than the list holds: only the operator can pass",
                 v::startChecksDropped)
         .labelledCounter("core_start_check_reports_total", "Start check reports, by what this node did with them",
                 "result", REPORT_LABELS, reportSuppliers(v))
         .labelledCounter("core_start_check_passes_total", "Operator passes of a start check part, by answer",
                 "result", new String[] {"accepted", "refused"},
                 new LongSupplier[] {v::startCheckPasses, v::startCheckPassesRefused})
         .gauge("core_deposits_wait", "0, or why every new deposit is refused and has to be sent again: 1 nobody has answered for the"
                 + " money database in a start check, 2 the money database is ahead of this core", v::depositsWait)
         .gauge("core_behind_cause", "0, or what proved that this core lost a part of its log: 1 unknown order, 2 a command of a"
                 + " known order that this core has not sent, 3 money database ahead, 4 a market that this core does not have or has with another row", v::coreBehindCause)
         .counter("core_feed_core_behind_refused_total", "Feed entries refused while the core is closed with CORE_BEHIND",
                 v::feedCoreBehindRefused)
         .counter("core_feed_market_mismatch_total", "Markets added at the match engine that this core was not waiting for or"
                 + " has with another row; a recorded one is closed with BOOK_PENDING and ADMIN", v::feedMarketMismatch)
         .gauge("core_exchange_hold_state", "0 open, 1 held, 2 sealed", v::exchangeHoldState)
         .gauge("core_exchange_hold_missing", "What a held exchange still lacks for a complete end, in bits: 1 commands, 2 releases,"
                 + " 4 start check, 8 core behind, 16 feed halted, 32 money journal off; 0 when it is not held", v::exchangeHoldMissing)
         .counter("core_exchange_hold_refused_total", "Commands refused because the exchange is held or sealed", v::exchangeHoldRefused)
         .counter("core_exchange_seal_dropped_total", "Feed entries, quotes and outside prices dropped because the exchange is sealed",
                 v::exchangeSealDropped)
         .gauge("core_order_id_skipped_ranges", "Order id ranges skipped at leader changes since the genesis", v::skippedIdRanges)
         .gauge("core_order_id_skipped_ranges_forgotten", "Skipped ranges older than the ones kept", v::skippedIdRangesForgotten)
         .gauge("core_feed_lane_halts", "Open GAP records in the replicated lane-halt table", v::feedLaneHalts)
         .gauge("core_feed_halt_table_overflow", "1 while the lane-halt overflow record is set (an operator latch)",
                 v::feedHaltTableOverflow)
         .labelledGauge("core_sessions", "Registered live sessions in the replicated session table, by class", "class",
                 SESSION_CLASS_LABELS, sessionSuppliers(v))
        // Counters (3.10 item 3 table)
         .counter("core_release_minted_up_to_total", "UP_TO releases minted (M1-M10)", v::releaseMintedUpTo)
         .counter("core_release_minted_order_total", "ORDER releases minted (M11, M12)", v::releaseMintedOrder)
         .counter("core_release_superseded_total",
                 "Release mints that replaced a pending release; its seq left the index and is never re-offered",
                 v::releaseSuperseded)
         .counter("core_release_confirmed_total", "Release backlog entries dropped by a dominating confirmation (C1, C2)",
                 v::releaseConfirmed)
         .counter("core_release_confirm_stale_total", "Release confirmations that dominated nothing (C3)", v::releaseConfirmStale)
         .counter("core_release_abandoned_total", "Release backlog entries abandoned by RELEASED 7", v::releaseAbandoned)
         .counter("core_release_skipped_total", "ORDER releases skipped on an F_ME_RELEASED order", v::releaseSkipped)
         .counter("core_me_leg_live_total", "LEG_LIVE release results acted on (C4, C5)", v::legLive)
         .counter("core_me_leg_live_duplicate_total", "LEG_LIVE copies deduplicated (C6)", v::legLiveDuplicate)
         .counter("core_orphan_cancel_total", "Orphan cancels minted (C4)", v::orphanCancels)
         .counter("core_backlog_parked_total", "Release backlog entries parked (C4 leg 0, C5, E3)", v::parked)
         .counter("core_released_late_total", "RELEASED copies arriving after the core's own release (U1)", v::releasedLate)
         .counter("core_me_invalid_total", "INVALID 8 on a pending command", v::meInvalid)
         .counter("core_me_release_early_total", "RELEASED 7 on a pending command", v::meReleaseEarly)
         .counter("core_me_amend_mismatch_total", "AMEND REJECTED reason 16 (the ME leg disagreed with the reference)",
                 v::meAmendMismatch)
         .counter("core_me_capacity_while_open_total", "CAPACITY outcomes while ME_CAPACITY was clear", v::capacityWhileOpen)
         .counter("core_me_capacity_outcome_total", "CAPACITY outcomes", v::capacityOutcomes)
         .counter("core_me_link_mismatch_total", "64/67 entries whose capacity, behaviour or size broke the bound ME link",
                 v::meLinkMismatch)
         .counter("core_me_ledger_size_clamped_total", "ledgerSize reports above the bound capacity (clamped)",
                 v::meLedgerSizeClamped)
         .counter("core_late_apply_on_dead_order_total", "APPLIED outcomes for an order the core had ended (U5, U5b)",
                 v::lateApplyOnDeadOrder)
         .counter("core_leg_zero_refused_total", "Terminals naming leg 0 refused by the engine guard", v::legZeroRefused)
         .counter("core_terminal_with_pending_create_total", "Terminals with a pending CREATE (R1 assertion, must stay 0)",
                 v::terminalWithPendingCreate)
        // Gauges
         .gauge("core_me_ledger_size", "Last ME command-ledger size the core applied (clamped to the capacity)", v::meLedgerSize)
         .gauge("core_me_ledger_capacity", "Bound ME command-ledger capacity (0 while unbound)", v::meLedgerCapacity)
         .gauge("core_me_capacity_estimate", "meLedgerSize + pending commands (the 3.5 capacity estimate e)", v::capacityEstimate)
         .gauge("core_dispatch_withheld", "Pending creates and amends the match engine is not given while the exchange only"
                 + " cancels (gate reason CANCELS_ONLY)", v::dispatchWithheld)
         .gauge("core_pending_commands", "Pending ME commands (trading and orphan cancels)", v::pendingCommands)
         .gauge("core_release_backlog", "Release backlog entries (every stage)", v::backlog)
         .gauge("core_release_backlog_parked", "Release backlog entries parked (operator exit)", v::backlogParked)
         .gauge("core_release_backlog_oldest_seq", "Lowest dispatchSeq of an unconfirmed release (0 = none)", v::backlogOldestSeq)
         .gauge("core_me_capacity_parked", "Pending commands waiting after a CAPACITY outcome", v::capacityParked)
         .gauge("core_behavior_version", "Recorded core behaviour version", v::coreBehaviorVersion)
         .gauge("core_pending_oldest_seq", "Lowest pending dispatchSeq of a trading command or orphan cancel (0 = none)",
                 v::pendingOldestSeq)
         .counter("core_egress_discard_closes_total",
                 "Resumable sessions closed on a NOT_CONNECTED or MAX_POSITION_EXCEEDED discard after a delivery",
                 discardCloses)
        // The K4 MarketTick counters and the per-market quote
         .counter("core_ticks_applied_total", "MarketTicks applied (version above the stored one)", v::ticksApplied)
         .counter("core_ticks_stale_total", "MarketTicks dropped at or below the stored bookVersion", v::ticksStale)
         .counter("core_ticks_invalid_total", "MarketTicks dropped as malformed, crossed or for an unknown market (a forwarder defect)",
                 v::ticksInvalid)
         .counter("core_ticks_epoch_drop_total", "MarketTicks dropped for a foreign meEpoch (a forwarder defect)", v::ticksEpochDrop)
         .counter("core_ticks_unbound_total", "MarketTicks dropped before the core bound an ME epoch (expected at genesis)",
                 v::ticksUnbound)
         .labelledGauge("core_market_book_version", "bookVersion of the last applied tick, by market", "market", MARKET_LABELS,
                 marketSuppliers(v::marketBookVersion), v::marketCount)
         .labelledGauge("core_market_best_bid", "Best bid (8 dp) of the last applied tick, by market", "market", MARKET_LABELS,
                 marketSuppliers(v::marketBestBid), v::marketCount)
         .labelledGauge("core_market_best_ask", "Best ask (8 dp) of the last applied tick, by market", "market", MARKET_LABELS,
                 marketSuppliers(v::marketBestAsk), v::marketCount)
         .labelledGauge("core_market_last_trade_id", "Last trade id the core holds, by market", "market", MARKET_LABELS,
                 marketSuppliers(v::marketLastTradeId), v::marketCount)
         .labelledGauge("core_market_tick_cluster_ms", "Cluster time (ms) of the last applied tick, by market (0 = none)", "market",
                 MARKET_LABELS, marketSuppliers(v::marketTickClusterMs), v::marketCount)
        // What halts a market, and what its stops wait for after a reopening
         .labelledGauge("core_market_circuit_breaker", "1 while the market's circuit breaker is tripped, by market", "market",
                 MARKET_LABELS, marketSuppliers(v::marketCircuitBreaker), v::marketCount)
         .labelledGauge("core_market_gate_reasons",
                 "Reason bitmask of the market's own order-entry gate (0 = open), by market; GLOBAL is core_order_entry_gate_reasons",
                 "market", MARKET_LABELS, marketSuppliers(v::marketGateReasons), v::marketCount)
         .labelledGauge("core_market_stops_waiting",
                 "1 while the stops of a reopened market wait for its first trade, by market", "market",
                 MARKET_LABELS, marketSuppliers(v::marketStopsWaiting), v::marketCount)
         .labelledGauge("core_market_halted_by", "Who holds the market halted, by market (0 nobody, 1 operator, 2 automatic)",
                 "market", MARKET_LABELS, marketSuppliers(v::marketHaltedBy), v::marketCount)
        // The outside price of a market: shown, it decides nothing
         .labelledGauge("core_market_reference_state", "Outside price, by market: 0 off, 1 live, 2 stale, 3 none", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceState), v::marketCount)
         .labelledGauge("core_market_reference_price", "Outside price (8 dp) the core holds, by market (0 = none)", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferencePrice), v::marketCount)
         .labelledGauge("core_market_reference_age_ms", "Age (ms of cluster time) of the outside price, by market", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceAgeMs), v::marketCount)
         .labelledGauge("core_market_reference_valid_until_cluster_ms",
                 "Last cluster time (ms) at which the outside price is live, by market (0 = no price)", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceValidUntilMs), v::marketCount)
         .labelledGauge("core_market_reference_sources", "Sources behind the outside price, by market", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceSources), v::marketCount)
         .labelledGauge("core_market_reference_difference_bps",
                 "Live outside price above (+) or below (-) the market's own last trade, by market", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceDifferenceBps), v::marketCount)
         .labelledGauge("core_market_reference_candidate_waiting",
                 "1 while a price more than one step away waits for its confirmations, by market", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceCandidate), v::marketCount)
         .labelledGauge("core_market_reference_followed_sender",
                 "Authenticated id of the price sender the market follows, by market (-1 = nobody)", "market",
                 MARKET_LABELS, marketSuppliers(v::marketReferenceFollowed), v::marketCount)
         .labelledGauge("core_market_reference_config_version", "Version of the recorded reference price settings, by market (0 = none recorded)",
                 "market", MARKET_LABELS, marketSuppliers(v::marketReferenceConfigVersion), v::marketCount)
         .labelledGauge("core_market_reference_source_id", "Recorded source id of the outside price, by market",
                 "market", MARKET_LABELS, marketSuppliers(v::marketReferenceSourceId), v::marketCount)
         .labelledGauge("core_market_reference_max_age_us", "Recorded age limit (us) of the outside price, by market",
                 "market", MARKET_LABELS, marketSuppliers(v::marketReferenceMaxAgeUs), v::marketCount)
         .labelledGauge("core_market_reference_step_bps", "Recorded step (bps) an outside price may move without confirmation, by market",
                 "market", MARKET_LABELS, marketSuppliers(v::marketReferenceStepBps), v::marketCount)
         .labelledGauge("core_market_reference_step_confirm", "Recorded confirmations a price more than one step away needs, by market",
                 "market", MARKET_LABELS, marketSuppliers(v::marketReferenceStepConfirm), v::marketCount)
         .labelledGauge("core_market_reference_max_skew_us", "Recorded time (us) an outside price may run ahead of the cluster, by market",
                 "market", MARKET_LABELS, marketSuppliers(v::marketReferenceMaxSkewUs), v::marketCount)
         .labelledCounter("core_reference_price_refused_total", "Outside price entries this node refused, by reason", "reason",
                 REFERENCE_REFUSAL_LABELS, referenceRefusals(v));
    }
}
