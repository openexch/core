// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreOrderView;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.SettleRejectReason;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Synchronous {@link CoreEventSink} that records every engine event inline on the calling thread:
 * no Disruptor, no threads. The engine calls these methods within {@code applyCommand}, so the
 * captured list is the complete, globally-ordered output stream the moment the call returns. This is
 * the test-side adapter of the outbound port; the determinism harness works precisely because the
 * engine depends on the port, not on the production publisher.
 */
public final class RecordingCoreSink implements CoreEventSink {

    private final List<CoreEngineEvent> events = new ArrayList<>();
    /** What StartCheckState (120) showed, one line per message; beside {@link #events}, whose rendering is a corpus. */
    private final List<String> startChecks = new ArrayList<>();

    public List<String> startChecks() {
        return Collections.unmodifiableList(startChecks);
    }

    @Override
    public void onStartCheckState(final com.openexchange.core.domain.StartCheckView s, final long atUs, final long logPosition,
                                  final boolean toOrigin) {
        final StringBuilder b = new StringBuilder(toOrigin ? "ORIGIN" : "ALL").append(" at ").append(atUs).append(" checks");
        for (int i = 0; i < s.openChecks(); i++) {
            b.append(' ').append(s.checkTerm(i)).append('@').append(s.checkTimeUs(i));
        }
        startChecks.add(b.append(" open ").append(s.openParts()).append(" older ").append(s.olderParts()).append(" dropped ")
                .append(s.checksDropped()).append(' ').append(s.behindCause()).append(' ').append(s.behindSeq()).append(' ')
                .append(s.behindOrderId()).append(' ').append(s.behindSinceUs()).toString());
    }

    /** What ExchangeHoldState (124) showed, one line per message; beside {@link #events} like the start checks. */
    private final List<String> holds = new ArrayList<>();

    public List<String> holds() {
        return Collections.unmodifiableList(holds);
    }

    @Override
    public void onExchangeHoldState(final long correlationId, final com.openexchange.core.domain.ExchangeHoldView v,
                                    final long logPosition, final boolean toOrigin) {
        holds.add((toOrigin ? "ORIGIN " : "ALL ") + correlationId + ' ' + v.state() + " id=" + v.restoreId() + " lifted="
                + v.lastLiftedRestoreId() + " branch=" + v.successorBranch() + " held=" + v.heldAtUs() + ',' + v.heldLogPosition()
                + ',' + v.heldMoneySeq() + " sealed=" + v.sealedAtUs() + ',' + v.sealedLogPosition() + ',' + v.sealedMoneySeq()
                + " money=" + v.moneySeq() + " feed=" + v.feedCursor() + " commands=" + v.pendingCommands() + " releases="
                + v.pendingReleases() + " missing=" + v.missing() + " accepted=" + v.acceptedMissing() + " at=" + logPosition);
    }

    @Override
    public void onDepositAck(long correlationId, long userId, int assetId, long amount, long newAvailable, boolean duplicate) {
        events.add(new CoreEngineEvent.DepositAck(correlationId, userId, assetId, amount, newAvailable, duplicate));
    }

    @Override
    public void onWithdrawAck(long correlationId, long userId, int assetId, long amount, long newAvailable, boolean duplicate) {
        events.add(new CoreEngineEvent.WithdrawAck(correlationId, userId, assetId, amount, newAvailable, duplicate));
    }

    @Override
    public void onBalanceUpdate(long userId, int assetId, long available, long locked) {
        events.add(new CoreEngineEvent.Balance(userId, assetId, available, locked));
    }

    @Override
    public void onSettlementApplied(long tradeId, long buyerUserId, long sellerUserId) {
        events.add(new CoreEngineEvent.Settled(tradeId, buyerUserId, sellerUserId));
    }

    @Override
    public void onWithdrawReject(long correlationId, long userId, int assetId, long amount, RejectReason reason) {
        events.add(new CoreEngineEvent.WithdrawReject(correlationId, userId, assetId, amount, reason));
    }

    @Override
    public void onLedgerUser(long correlationId, com.openexchange.core.domain.Account account, int balances, int holds) {
        final long userId = account.userId();
        events.add(new CoreEngineEvent.LedgerUser(correlationId, userId, balances, holds));
        account.forEachNonZeroBalance((assetId, available, locked) ->
                events.add(new CoreEngineEvent.LedgerBalance(userId, assetId, available, locked)));
        account.forEachHoldByOrderId((orderId, assetId, remaining) ->
                events.add(new CoreEngineEvent.LedgerHold(orderId, userId, assetId, remaining)));
    }

    @Override
    public void onHaltState(final long correlationId, final com.openexchange.core.domain.HaltState state,
                            final long asOfLogPosition) {
        events.add(new CoreEngineEvent.HaltStateReply(correlationId, state, asOfLogPosition));
    }

    @Override
    public void onLedgerPageEnd(long correlationId, int users, int balances, int holds, long nextUserId, long asOfLogPosition,
                                long ledgerChangedAt, long consumePosition, long lastAppliedTradeId, long journalSeq) {
        events.add(new CoreEngineEvent.LedgerPageEnd(correlationId, users, balances, holds, nextUserId, asOfLogPosition,
                ledgerChangedAt, consumePosition, lastAppliedTradeId, journalSeq));
    }

    @Override
    public void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId,
                                     boolean journalEnabled) {
        events.add(new CoreEngineEvent.FeedPositionReport(
                correlationId, consumePosition, lastAppliedTradeId, journalEnabled));
    }

    @Override
    public void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId, boolean journalEnabled,
                                     long meEpoch, long lastAppliedJournalSeq, boolean feedHalted, FeedHaltReason haltReason,
                                     long differingDuplicates, long lastDifferingDuplicateSeq,
                                     long lastDifferingDuplicateIdentity, long lastComparableJournalSeq) {
        events.add(new CoreEngineEvent.FeedPositionReport(correlationId, consumePosition, lastAppliedTradeId, journalEnabled,
                meEpoch, lastAppliedJournalSeq, feedHalted, haltReason, differingDuplicates, lastDifferingDuplicateSeq,
                lastDifferingDuplicateIdentity, lastComparableJournalSeq));
    }

    @Override
    public void onFeedLatch(FeedHaltReason reason, long expected, long seen, long skip, long rawTradeId) {
        events.add(new CoreEngineEvent.FeedLatch(reason, expected, seen, skip, rawTradeId));
    }

    @Override
    public void onFeedLatchCleared(FeedHaltReason reason, long journalSeq, boolean auto) {
        events.add(new CoreEngineEvent.FeedLatchCleared(reason, journalSeq, auto));
    }

    @Override
    public void onGateAutoReopen(long journalSeq, boolean opened, int gateReasons, int laneHalts) {
        events.add(new CoreEngineEvent.GateAutoReopen(journalSeq, opened, gateReasons, laneHalts));
    }

    @Override
    public void onSettleFault(long tradeId, long orderId, long userId, int assetId,
                              long drawnFromAvailable, long uncovered) {
        events.add(new CoreEngineEvent.SettleFault(tradeId, orderId, userId, assetId,
                drawnFromAvailable, uncovered));
    }

    public List<CoreEngineEvent> events() {
        return Collections.unmodifiableList(events);
    }

    /** Clear the captured stream — for tests that assert only a later phase's output (e.g. a query answer). */
    public void reset() {
        events.clear();
    }

    /** Render the full captured stream to canonical text, one event per line (trailing newline). */
    public String render() {
        StringBuilder sb = new StringBuilder();
        for (CoreEngineEvent e : events) {
            sb.append(e.render()).append('\n');
        }
        return sb.toString();
    }

    @Override
    public void onSettleRejected(long tradeId, int marketId, long journalPosition, SettleRejectReason reason, long detail) {
        events.add(new CoreEngineEvent.SettleRejected(tradeId, marketId, journalPosition, reason, detail));
    }

    @Override
    public void onOrderReject(long correlationId, long requestIdHigh, long requestIdLow, long userId, long orderId,
                              int marketId, int refTemplateId, CoreRejectReason reason, int meReason, long detail,
                              long rejectedAtUs) {
        events.add(new CoreEngineEvent.OrderReject(correlationId, userId, orderId, marketId, refTemplateId, reason, detail));
    }

    @Override
    public void onAdminAck(long correlationId, int refTemplateId, AdminResult result, int reason, long configVersion) {
        events.add(new CoreEngineEvent.AdminAck(correlationId, refTemplateId, result, reason, configVersion));
    }

    @Override
    public void onAdmissionState(int marketId, GateState gateState, GateReason gateReason, com.openexchange.core.domain.HaltedBy haltedBy,
                                 long atUs, long logPosition, boolean toOrigin, int gateReasons) {
        events.add(new CoreEngineEvent.AdmissionState(marketId, gateState, gateReason, haltedBy, toOrigin, gateReasons));
    }

    @Override
    public void onOrderAck(long correlationId, long requestIdHigh, long requestIdLow, long orderId, long userId, int marketId,
                           OrderStatus status, boolean duplicate, int holdAssetId, long holdAmount, long acceptedAtUs, long eventSeq) {
        throw new UnsupportedOperationException("the engine acks with the money schema 11 quantities");
    }

    @Override
    public void onOrderAck(long correlationId, long requestIdHigh, long requestIdLow, long orderId, long userId, int marketId,
                           OrderStatus status, boolean duplicate, int holdAssetId, long holdAmount, long acceptedAtUs, long eventSeq,
                           long filledQty, long remainingQty, long cumQuoteQty) {
        events.add(new CoreEngineEvent.OrderAck(correlationId, orderId, userId, marketId, status, duplicate, holdAssetId, holdAmount,
                eventSeq, filledQty, remainingQty, cumQuoteQty));
    }

    @Override
    public void onOrderEvent(long eventSeq, long logPosition, CoreOrderView o, EventKind kind, CoreRejectReason reason,
                             long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs) {
        events.add(new CoreEngineEvent.OrderEvent(eventSeq, o.orderId(), o.userId(), o.marketId(), kind,
                OrderStatus.fromCode(o.statusCode()), reason, o.price(), o.quantity(), o.filledQty(), o.remainingQty(),
                lastPrice, lastQty, tradeId, o.meOrderId(), o.holdAssetId(), o.holdAmount(), holdRemaining));
    }

    @Override
    public void onOrderEvent(long eventSeq, long logPosition, CoreOrderView o, EventKind kind, CoreRejectReason reason,
                             long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs, int meReason) {
        events.add(new CoreEngineEvent.OrderEvent(eventSeq, o.orderId(), o.userId(), o.marketId(), kind,
                OrderStatus.fromCode(o.statusCode()), reason, o.price(), o.quantity(), o.filledQty(), o.remainingQty(),
                lastPrice, lastQty, tradeId, o.meOrderId(), o.holdAssetId(), o.holdAmount(), holdRemaining, meReason));
    }

    @Override
    public void onOrderEvent(long eventSeq, long logPosition, CoreOrderView o, EventKind kind, CoreRejectReason reason,
                             long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs, int meReason,
                             int liquidity) {
        events.add(new CoreEngineEvent.OrderEvent(eventSeq, o.orderId(), o.userId(), o.marketId(), kind,
                OrderStatus.fromCode(o.statusCode()), reason, o.price(), o.quantity(), o.filledQty(), o.remainingQty(),
                lastPrice, lastQty, tradeId, o.meOrderId(), o.holdAssetId(), o.holdAmount(), holdRemaining, meReason,
                liquidity, o.cumQuoteQty(), o.replaceClientOrderIdHigh(), o.replaceClientOrderIdLow()));
    }

    @Override
    public void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                             long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                             long quantity, long budget, int timeInForceCode) {
        onMeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, com.openexchange.core.domain.ReleaseScope.UP_TO, 0L, 0L);
    }

    @Override
    public void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                             long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                             long quantity, long budget, int timeInForceCode, com.openexchange.core.domain.ReleaseScope releaseScope,
                             long expectedOldRemaining, long executeBeforeUs) {
        events.add(new CoreEngineEvent.MeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId,
                oldOrderId, marketId, orderTypeCode, sideCode, price, quantity, budget, timeInForceCode, releaseScope,
                expectedOldRemaining, executeBeforeUs));
    }

    @Override
    public void onReleaseEffect(long orderId, long floor, com.openexchange.core.domain.ReleaseScope scope,
                                com.openexchange.core.domain.ReleaseResult result, int row) {
        events.add(new CoreEngineEvent.ReleaseEffect(orderId, floor, scope, result, row));
    }

    @Override
    public void onDepositReject(long correlationId, long requestIdHigh, long requestIdLow, long userId, int assetId, long amount,
                                RejectReason reason) {
        events.add(new CoreEngineEvent.DepositReject(correlationId, userId, assetId, amount, reason));
    }

    @Override
    public void onConfigApplied(ConfigKind kind, int marketId, long configVersion, long logPosition) {
        events.add(new CoreEngineEvent.ConfigApplied(kind, marketId, configVersion));
    }

    @Override
    public void onReferencePriceAck(long correlationId, int accepted, int refused, int firstRefusedMarketId,
                                    com.openexchange.core.domain.ReferencePriceRefusal firstReason) {
        events.add(new CoreEngineEvent.ReferencePriceAck(correlationId, accepted, refused, firstRefusedMarketId, firstReason));
    }

    // ---- ----

    @Override
    public void onOrderFault(OrderFaultKind kind, long orderId, long userId, int marketId, long tradeId, long amount, long logPosition) {
        events.add(new CoreEngineEvent.OrderFault(kind, orderId, userId, marketId, tradeId, amount));
    }

    @Override
    public void onOrderSnapshotBatch(long correlationId, CoreOrderView[] page, int count) {
        for (int i = 0; i < count; i++) {
            final CoreOrderView o = page[i];
            events.add(new CoreEngineEvent.OrderSnapshotEntry(correlationId, o.orderId(), o.userId(), o.marketId(),
                    OrderStatus.fromCode(o.statusCode()), o.price(), o.quantity(), o.filledQty(), o.remainingQty(), o.holdAssetId(),
                    o.holdAmount(), o.meOrderId(), o.sliceSeq(), o.cumQuoteQty()));
        }
    }

    @Override
    public void onOrderSnapshotEnd(long correlationId, int entryCount, long nextOrderId, long asOfLogPosition) {
        events.add(new CoreEngineEvent.OrderSnapshotEnd(correlationId, entryCount, nextOrderId));
    }

    @Override
    public void onPendingDispatchEnd(long correlationId, int count, long headDispatchSeq) {
        events.add(new CoreEngineEvent.PendingDispatchEnd(correlationId, count, headDispatchSeq));
    }

    @Override
    public void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                  long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                  long quantity, long budget, int timeInForceCode) {
        onMeDispatchReply(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, com.openexchange.core.domain.ReleaseScope.UP_TO, 0L, 0L);
    }

    @Override
    public void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                  long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                  long quantity, long budget, int timeInForceCode,
                                  com.openexchange.core.domain.ReleaseScope releaseScope, long expectedOldRemaining,
                                  long executeBeforeUs) {
        events.add(new CoreEngineEvent.MeDispatchReply(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId,
                oldOrderId, marketId, orderTypeCode, sideCode, price, quantity, budget, timeInForceCode, releaseScope,
                expectedOldRemaining, executeBeforeUs));
    }

    // ---- gateway query replies ----

    private final org.agrona.concurrent.UnsafeBuffer replayRecord = new org.agrona.concurrent.UnsafeBuffer(
            new byte[com.openexchange.core.infrastructure.generated.OrderEventDecoder.BLOCK_LENGTH]);
    private final com.openexchange.core.infrastructure.generated.OrderEventDecoder replayDecoder =
            new com.openexchange.core.infrastructure.generated.OrderEventDecoder();

    @Override
    public void onOrderEventsPage(long correlationId, com.openexchange.core.domain.OrderEventRecords records, long firstEventSeq,
                                  int count) {
        final int length = records.recordLength();
        for (int i = 0; i < count; i++) {
            records.copyRecord(firstEventSeq + i, replayRecord, 0);
            final var d = replayDecoder.wrap(replayRecord, 0, length,
                    com.openexchange.core.infrastructure.generated.OrderEventDecoder.SCHEMA_VERSION);
            final StringBuilder hex = new StringBuilder(length * 2);
            for (int b = 0; b < length; b++) {
                hex.append(String.format("%02x", replayRecord.getByte(b)));
            }
            events.add(new CoreEngineEvent.OrderEventReplay(correlationId, d.eventSeq(), d.logPosition(), d.orderId(), d.userId(),
                    d.marketId(), d.eventKind().name(), d.status().name(), d.reason().name(), d.price(), d.quantity(),
                    d.filledQty(), d.remainingQty(), d.lastPrice(), d.lastQty(), d.tradeId(), d.meOrderId(), d.holdAssetId(),
                    d.holdAmount(), d.holdRemaining(), d.meReason(), d.liquidityRaw(), d.cumQuoteQty(),
                    d.replaceClientOrderIdHigh(), d.replaceClientOrderIdLow(), hex.toString()));
        }
    }

    @Override
    public void onOrderEventsEnd(long correlationId, int count, long firstAvailableSeq, long lastSeq, long nextFromSeq,
                                 long genesisId) {
        // genesisId is not recorded: a reply is not state, and the determinism corpus rendering stays as it was
        events.add(new CoreEngineEvent.OrderEventsEnd(correlationId, count, firstAvailableSeq, lastSeq, nextFromSeq));
    }

    @Override
    public void onUserBalances(long correlationId, long userId, boolean known, long asOfLogPosition,
                               com.openexchange.core.domain.Account account) {
        final StringBuilder lines = new StringBuilder();
        if (account != null) {
            account.forEachNonZeroBalance((assetId, available, locked) -> {
                if (lines.length() > 0) {
                    lines.append(' ');
                }
                lines.append(assetId).append(':').append(available).append('/').append(locked);
            });
        }
        events.add(new CoreEngineEvent.UserBalances(correlationId, userId, known, lines.toString()));
    }

    @Override
    public void onCoreConfigReport(long correlationId, com.openexchange.core.domain.CoreConfigReportView r, long asOfLogPosition) {
        final List<String> markets = new ArrayList<>();
        for (int i = 0; i < r.marketCount(); i++) {
            markets.add(String.format("%d:%s base=%d quote=%d tick=%d min=%d max=%d lot=%d minQty=%d maxQty=%d minNotional=%d maxNotional=%d risk=%d gate=%d reasons=0x%x breaker=%d",
                    r.marketId(i), r.symbol(i), r.baseAssetId(i), r.quoteAssetId(i), r.tickSize(i), r.minPrice(i), r.maxPrice(i),
                    r.lotSize(i), r.minQuantity(i), r.maxQuantity(i), r.minNotional(i), r.maxNotional(i), r.riskConfigVersion(i),
                    r.marketGateStateCode(i), r.marketGateReasons(i), r.haltedBy(i).code()));
        }
        final List<String> assets = new ArrayList<>();
        for (int i = 0; i < r.assetCount(); i++) {
            assets.add(r.assetId(i) + ":" + r.assetCode(i) + "/" + r.assetScale(i));
        }
        events.add(new CoreEngineEvent.CoreConfigReport(correlationId, r.configVersion(), r.behaviorVersion(), r.limitsVersion(),
                r.orderRequestTtlMs(), r.moneyRequestTtlMs(), r.orderEventRingCapacity(), r.maxRememberedRequests(), r.maxUsers(), r.maxOpenOrders(),
                r.gateStateCode(), r.gateReasons(), markets, assets));
    }
}
