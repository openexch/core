// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Outbound port: the money domain emits its events through this interface, in money terms
 * (primitives only, zero allocation). The production adapter ({@code CoreEventPublisher})
 * encodes these to SBE egress; the test adapter ({@code RecordingCoreSink}) captures them for
 * golden rendering. The domain and the engine depend only on this port, never on an adapter — which
 * is exactly what lets the determinism harness swap the adapter with no engine change.
 *
 * <p>All events are invoked synchronously on the single engine thread within {@code applyCommand},
 * so the captured stream is the complete, globally-ordered output the moment the call returns.</p>
 */
public interface CoreEventSink {

    /**
     * A deposit was applied: {@code amount} of {@code assetId} credited to the user's available balance.
     * {@code correlationId} echoes the request's client-chosen id (0 = fire-and-forget). Emitted before
     * the resulting {@link #onBalanceUpdate}. {@code newAvailable} is the post-credit available balance.
     */
    void onDepositAck(long correlationId, long userId, int assetId, long amount, long newAvailable, boolean duplicate);

    /**
     * A withdrawal was applied: {@code amount} of {@code assetId} debited from the user's available
     * balance. {@code correlationId} echoes the request's client-chosen id. Emitted before the resulting
     * {@link #onBalanceUpdate}. {@code newAvailable} is the post-debit available balance.
     */
    void onWithdrawAck(long correlationId, long userId, int assetId, long amount, long newAvailable, boolean duplicate);

    /** A user's balance for one asset changed to these new (available, locked) values. */
    void onBalanceUpdate(long userId, int assetId, long available, long locked);

    /** A trade settled, after the balance updates for both parties. Node-local: no client is told. */
    default void onSettlementApplied(long tradeId, long buyerUserId, long sellerUserId) { }

    /** A withdrawal was rejected (no state change). */
    void onWithdrawReject(long correlationId, long userId, int assetId, long amount, RejectReason reason);

    // ---- read-only snapshot queries (a stream of entries terminated by an *End with a count) ----

    /**
     * One user of a ledger page, with {@code balances} non-zero balances and {@code holds} holds: all it has.
     * {@code account} is read during the call only.
     */
    void onLedgerUser(long correlationId, Account account, int balances, int holds);

    /** Terminates a ledger page (wire {@code LedgerPageEnd}): its row counts, where to go on, and the state's position. */
    void onLedgerPageEnd(long correlationId, int users, int balances, int holds, long nextUserId, long asOfLogPosition,
                         long ledgerChangedAt, long consumePosition, long lastAppliedTradeId, long journalSeq);

    /**
     * Answers a {@code QueryFeedPosition}: how far into the ME settlement journal this ledger has
     * applied ({@code consumePosition} = journal egressSeq watermark) and the settlement high-water
     * ({@code lastAppliedTradeId}). The settlement bridge resumes the journal from these.
     */
    void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId,
                              boolean journalEnabled);

    /**
     * EXCEPTIONAL: a settle leg could not draw fully from its order hold, or its payee could not be
     * credited: an invariant breach inside core (every trade is bound to holds that cover it before it
     * applies). {@code drawnFromAvailable} is always 0: a debit never touches the payer's available
     * balance. {@code uncovered} could not be moved at all (the counterparty was credited only what was
     * debited, so conservation holds). MUST be alerted on.
     */
    void onSettleFault(long tradeId, long orderId, long userId, int assetId,
                       long drawnFromAvailable, long uncovered);

    /**
     * EXCEPTIONAL: a feed settle failed pre-validation and was refused with NO mutation and NO
     * journal-cursor advance ({@code journalPosition} is the refused entry's position so the feed can
     * see exactly where it stopped). {@code detail} is the offending value (marketId, price, quantity).
     * MUST be alerted on: the feed is delivering trades this ledger cannot book.
     */
    void onSettleRejected(long tradeId, int marketId, long journalPosition, SettleRejectReason reason, long detail);

    // ---- session authority, admin and gate outcomes ----

    /** ORIGIN reject of an ingress command (wire OrderReject). refTemplateId names the refused template. */
    void onOrderReject(long correlationId, long requestIdHigh, long requestIdLow, long userId, long orderId,
                       int marketId, int refTemplateId, CoreRejectReason reason, int meReason, long detail,
                       long rejectedAtUs);

    /** ORIGIN reply to an admin command or RegisterSession (wire AdminAck). */
    void onAdminAck(long correlationId, int refTemplateId, AdminResult result, int reason, long configVersion);

    /**
     * Gate state for one market (0 = global) with every gate reason and who tripped its breaker ({@link HaltedBy#NONE}:
     * not tripped); BROADCAST on control, or ORIGIN when answering RegisterSession.
     */
    void onAdmissionState(int marketId, GateState gateState, GateReason gateReason, HaltedBy haltedBy,
                          long atUs, long logPosition, boolean toOrigin, int gateReasons);

    /**
     * The open start checks and the CORE_BEHIND record (wire StartCheckState): BROADCAST on every change, ORIGIN to a
     * session that registers. {@code atUs} is epoch microseconds.
     */
    default void onStartCheckState(StartCheckView state, long atUs, long logPosition, boolean toOrigin) { }

    /** Answers a {@code RequestHaltState}: what stops the feed or the exchange at {@code asOfLogPosition}. */
    default void onHaltState(long correlationId, HaltState state, long asOfLogPosition) { }

    /**
     * The hold and the seal of the exchange (wire ExchangeHoldState): BROADCAST on control (correlationId 0) at every
     * change, ORIGIN to a session that asks.
     */
    default void onExchangeHoldState(long correlationId, ExchangeHoldView state, long logPosition, boolean toOrigin) { }

    // ---- order admission, dispatch, money requestId outcomes, config ----

    /** ORIGIN reply to CreateOrder/CancelOrder/AmendOrder (wire OrderAck). */
    void onOrderAck(long correlationId, long requestIdHigh, long requestIdLow, long orderId, long userId, int marketId,
                    OrderStatus status, boolean duplicate, int holdAssetId, long holdAmount, long acceptedAtUs, long eventSeq);

    /** BROADCAST orders channel (wire OrderEvent): one per transition, dense eventSeq. */
    void onOrderEvent(long eventSeq, long logPosition, CoreOrderView order, EventKind kind, CoreRejectReason reason,
                      long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs);

    /** BROADCAST dispatch channel (wire MeDispatch): one durable ME command the forwarder relays verbatim. */
    void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                      long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                      long quantity, long budget, int timeInForceCode);

    /** ORIGIN: a deposit was refused (wire DepositReject); v5 emitted nothing here (critic D13). */
    void onDepositReject(long correlationId, long requestIdHigh, long requestIdLow, long userId, int assetId, long amount,
                         RejectReason reason);

    /** BROADCAST control: a config record was applied (wire ConfigApplied). */
    void onConfigApplied(ConfigKind kind, int marketId, long configVersion, long logPosition);

    /**
     * ORIGIN reply to ReferencePrices (wire ReferencePriceAck): how many entries were taken and refused, and the first
     * refused market with its reason (0 and NONE when none was).
     */
    default void onReferencePriceAck(long correlationId, int accepted, int refused, int firstRefusedMarketId,
                                     ReferencePriceRefusal firstReason) { }

    // ---- (defaults are no-ops so that test fakes outside the order scope need not change) ----

    /** BROADCAST control: an order-level anomaly, settled and reported (wire OrderFault 113). */
    default void onOrderFault(OrderFaultKind kind, long orderId, long userId, int marketId, long tradeId, long amount,
                              long logPosition) { }

    /** ORIGIN reply page for RequestOrderSnapshot (wire OrderSnapshotBatch 106, framed by the publisher). */
    default void onOrderSnapshotBatch(long correlationId, CoreOrderView[] page, int count) { }

    /** ORIGIN terminator for RequestOrderSnapshot (wire OrderSnapshotEnd 107). */
    default void onOrderSnapshotEnd(long correlationId, int entryCount, long nextOrderId, long asOfLogPosition) { }

    /** ORIGIN terminator for RequestPendingDispatch (wire PendingDispatchEnd 108). */
    default void onPendingDispatchEnd(long correlationId, int count, long headDispatchSeq) { }

    /** ORIGIN re-emission of a pending MeDispatch for RequestPendingDispatch (same wire frame 104). */
    default void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                   long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                   long quantity, long budget, int timeInForceCode) { }

    // ---- (contract section 15). Defaults delegate to the methods, so every existing sink compiles unchanged;
    //      the engine calls these, the publisher overrides them and writes the v7 fields. ----

    /**
     * {@link #onFeedPositionReport(long, long, long, boolean)} with the feed state (3.6) and the duplicates whose content
     * differed, and the last entry a copy is compared with: all zero before the match epoch is bound.
     */
    default void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId, boolean journalEnabled,
                                      long meEpoch, long lastAppliedJournalSeq, boolean feedHalted, FeedHaltReason haltReason,
                                      long differingDuplicates, long lastDifferingDuplicateSeq,
                                      long lastDifferingDuplicateIdentity, long lastComparableJournalSeq) {
        onFeedPositionReport(correlationId, consumePosition, lastAppliedTradeId, journalEnabled);
    }

    /** {@link #onOrderEvent} with the ME reason code (D9b); 255 = not ME-sourced, always 255 under v1/v2. */
    default void onOrderEvent(long eventSeq, long logPosition, CoreOrderView order, EventKind kind, CoreRejectReason reason,
                              long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs, int meReason) {
        onOrderEvent(eventSeq, logPosition, order, kind, reason, lastPrice, lastQty, tradeId, holdRemaining, updatedAtUs);
    }

    /**
     * Money schema 11: {@link #onOrderEvent} with the fill's liquidity ({@link OrderJournalSink#LIQUIDITY_NONE},
     * {@code _TAKER} or {@code _MAKER}: the order journal's codes and the same value). The engine calls this one; the
     * publisher overrides it and writes the v11 fields.
     */
    default void onOrderEvent(long eventSeq, long logPosition, CoreOrderView order, EventKind kind, CoreRejectReason reason,
                              long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs, int meReason,
                              int liquidity) {
        onOrderEvent(eventSeq, logPosition, order, kind, reason, lastPrice, lastQty, tradeId, holdRemaining, updatedAtUs,
                meReason);
    }

    /**
     * Money schema 11: {@link #onOrderAck} with the live record's cumulative quantities after the apply
     * ({@code filledQty}, {@code remainingQty}, {@code cumQuoteQty}), all 0 when the record is gone. The engine calls
     * this one; the publisher overrides it and writes the v11 fields.
     */
    default void onOrderAck(long correlationId, long requestIdHigh, long requestIdLow, long orderId, long userId, int marketId,
                            OrderStatus status, boolean duplicate, int holdAssetId, long holdAmount, long acceptedAtUs,
                            long eventSeq, long filledQty, long remainingQty, long cumQuoteQty) {
        onOrderAck(correlationId, requestIdHigh, requestIdLow, orderId, userId, marketId, status, duplicate, holdAssetId,
                holdAmount, acceptedAtUs, eventSeq);
    }

    /**
     * Node-local observability (review 2 FIX-F): a feed latch was raised or replaced (5.2). Never wire bytes (production
     * alerting reads the OrderFault{FEED_HALT}); {@code rawTradeId} is the refused frame's own tradeId, diagnostic only.
     */
    default void onFeedLatch(FeedHaltReason reason, long expected, long seen, long skip, long rawTradeId) { }

    /** Node-local observability: a latch was cleared by the reach-clear ({@code auto}) or by FeedLatchClear 76. */
    default void onFeedLatchCleared(FeedHaltReason reason, long journalSeq, boolean auto) { }

    /**
     * Node-local observability (the "auto-reopen" control event; no wire bytes, the AdmissionState
     * broadcast is the wire signal): the apply that moved the cursor to {@code journalSeq} cleared the GLOBAL BRIDGE_HALT
     * bit because the last GAP holder went. {@code opened} is true when the gate is now OPEN, false when another reason
     * (an operator SUSPEND, GENESIS, ME_CAPACITY, ...) keeps it SUSPENDED; {@code gateReasons} is the GLOBAL bitmask after
     * the clear and {@code laneHalts} the open GAP records (0).
     */
    default void onGateAutoReopen(long journalSeq, boolean opened, int gateReasons, int laneHalts) { }

    // ---- (contract section 4). Defaults delegate to the forms, so every existing sink compiles unchanged; the
    //      engine calls these, the publisher overrides them and writes MeDispatch fields 15 to 17. ----

    /**
     * {@link #onMeDispatch} with the v7 fields: {@code releaseScope} (read only on RELEASE_ID, UP_TO otherwise) and
     * {@code expectedOldRemaining} (the old leg's remainingQty at an AMEND mint under behaviour v3, else 0), and v14's
     * {@code executeBeforeUs} (the match engine does not execute the command after it; 0 = no limit).
     */
    default void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                              long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                              long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                              long expectedOldRemaining, long executeBeforeUs) {
        onMeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode);
    }

    /** {@link #onMeDispatchReply} with the same fields, equal to the minted frame field for field. */
    default void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                   long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                   long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                                   long expectedOldRemaining, long executeBeforeUs) {
        onMeDispatchReply(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode);
    }

    /**
     * Node-local observability (no wire bytes, like {@link #onFeedLatch}): one release-backlog effect, its row
     * code ({@code 1..6} = C1..C6, {@code 11..14} = E1..E4, {@code 21} = abandonment). {@code result} is null for the
     * orphan rows and the abandonment, which are not release results.
     */
    default void onReleaseEffect(long orderId, long floor, ReleaseScope scope, ReleaseResult result, int row) { }

    // ---- gateway queries (defaults are no-ops so that sinks outside their scope need not change) ----

    /**
     * ORIGIN reply entries for RequestOrderEvents (wire OrderEventsPage, framed by the publisher): the {@code count}
     * retained events from {@code firstEventSeq} on, ascending and dense.
     */
    default void onOrderEventsPage(long correlationId, OrderEventRecords records, long firstEventSeq, int count) { }

    /**
     * ORIGIN terminator for RequestOrderEvents (wire OrderEventsEnd). {@code genesisId} is the recorded CoreConfig's
     * genesis id, 0 while none is recorded.
     */
    default void onOrderEventsEnd(long correlationId, int count, long firstAvailableSeq, long lastSeq, long nextFromSeq,
                                  long genesisId) { }

    /**
     * ORIGIN reply to RequestUserBalances (wire UserBalances). {@code account} is null when no account record exists
     * ({@code known} false); the publisher writes one entry per asset with a nonzero available or locked amount.
     */
    default void onUserBalances(long correlationId, long userId, boolean known, long asOfLogPosition, Account account) { }

    /** ORIGIN reply to RequestCoreConfig (wire CoreConfigReport). The view is valid only during the call. */
    default void onCoreConfigReport(long correlationId, CoreConfigReportView report, long asOfLogPosition) { }
}
