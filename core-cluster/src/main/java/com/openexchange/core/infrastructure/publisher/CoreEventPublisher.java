// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.publisher;

import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.CoreOrderView;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.CoreConfigReportView;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.OrderEventRecords;
import com.openexchange.core.infrastructure.generated.AdminAckEncoder;
import com.openexchange.core.infrastructure.generated.CoreConfigReportEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventsEndEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventsPageEncoder;
import com.openexchange.core.infrastructure.generated.UserBalancesEncoder;
import com.openexchange.core.infrastructure.generated.ConfigAppliedEncoder;
import com.openexchange.core.infrastructure.generated.OrderFaultEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.PendingDispatchEndEncoder;
import com.openexchange.core.infrastructure.generated.DepositRejectEncoder;
import com.openexchange.core.infrastructure.generated.MeDispatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventEncoder;
import com.openexchange.core.infrastructure.generated.AdmissionStateEncoder;
import com.openexchange.core.infrastructure.generated.BalanceSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectEncoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateEncoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.DepositAckEncoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportEncoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEndEncoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEntryEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SettleFaultEncoder;
import com.openexchange.core.infrastructure.generated.SettleRejectedEncoder;
import com.openexchange.core.infrastructure.generated.SettlementAppliedEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawAckEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawRejectEncoder;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.function.BooleanSupplier;

/**
 * Outbound adapter: implements the domain {@link CoreEventSink} port by encoding each event to SBE
 * and handing the bytes to an {@link Egress} transport. The engine emits money events through the port
 * with no knowledge of SBE or Aeron; this adapter is the only place the wire format lives.
 *
 * <p>Single-threaded (the cluster service thread); one reusable buffer, no per-event allocation. Money
 * egress is <b>reliable</b> — it must never be shed — so {@link Egress} is expected to apply
 * backpressure rather than drop.</p>
 *
 * <p><b>Routing.</b> Each flush also names its {@link Routing}: request-scoped events (acks, rejects,
 * query replies) are {@code ORIGIN} — intended only for the session whose command produced them —
 * while genuinely shared streams (live balance updates, settlements) are {@code BROADCAST}. The
 * classification lives here, next to the channel classification, because this is the only class that
 * knows which encoder it just used; the publisher stays transport-free — it signals <em>intent</em>,
 * and the transport resolves which session the origin actually is. The one context-dependent method is
 * {@link #onBalanceUpdate}: a balance-snapshot reply streams its entries through it (see
 * {@code SessionEgressQueue#subscribe}), so it asks {@link #queryReplyContext} — query commands mutate
 * nothing and emit only reply frames, so while one is being dispatched every emission is
 * origin-scoped.</p>
 */
public final class CoreEventPublisher implements CoreEventSink {

    /** Who a frame is for. Transport-side only: it decides which queue a frame lands in, never bytes. */
    public enum Routing {
        /** Request-scoped: deliver only to the session whose command is currently being applied. */
        ORIGIN,
        /** Shared stream: deliver to every session subscribed to the frame's channel. */
        BROADCAST
    }

    /** The reliable egress transport (a positioned, flow-controlled channel — never lossy). */
    public interface Egress {
        /**
         * @param channel one of the {@code CH_*} constants — which class of egress this frame is, so the
         *                transport can skip sessions that did not subscribe to it
         * @param routing {@link Routing#ORIGIN} for request-scoped frames (only the commanding session),
         *                {@link Routing#BROADCAST} for shared streams (every subscribed session)
         */
        void emit(MutableDirectBuffer buffer, int offset, int length, int channel, Routing routing);
    }

    /**
     * Optional second sink for LIVE balance updates only — the balance-feed side-channel's intake.
     * Called from {@link #onBalanceUpdate} precisely when the emission is a live ({@code BROADCAST})
     * update, never for snapshot-reply entries: a query reply is one session's answer, not a change.
     * Decoded values rather than bytes, because the tap's consumer conflates by (userId, assetId)
     * and re-encodes on its own thread. Like {@link Egress}, this is a signal — the publisher stays
     * transport-free; wiring lives at the service/runtime boundary. Runs during apply on EVERY node
     * (followers too), deliberately: the feed's store stays current everywhere, so a follower that
     * gains leadership can replay it as a feed baseline.
     */
    public interface LiveBalanceTap {
        LiveBalanceTap NONE = (userId, assetId, available, locked) -> { };

        void onLiveBalance(long userId, int assetId, long available, long locked);
    }

    // Egress channels. These mirror the EgressChannels bit set in money-schema.xml and are the unit a
    // session subscribes to. Classification lives here because this is the only class that knows which
    // encoder it just used; the engine stays free of transport concepts.
    /** Responses to the client's own commands: acks, rejects, feed position. */
    public static final int CH_ACKS = 1;
    /** The BalanceUpdate firehose: one frame per changed (user, asset) line. */
    public static final int CH_BALANCES = 1 << 1;
    /** SettlementApplied and SettleFault. */
    public static final int CH_SETTLEMENTS = 1 << 2;
    /** Snapshot streams and their terminators. */
    public static final int CH_SNAPSHOTS = 1 << 3;
    /** v6: OrderEvent / OrderEventBatch (gateways). */
    public static final int CH_ORDERS = 1 << 4;
    /** v6: MeDispatch / MeDispatchBatch (forwarder sessions). */
    public static final int CH_DISPATCH = 1 << 5;
    /** v6: AdmissionState (gate and breaker changes). */
    public static final int CH_CONTROL = 1 << 6;
    /**
     * What a session gets when it never subscribes or registers: the four pre-v6 channels. The three
     * v6 streams are opt-in (RegisterSession), so a v5-era tool never receives the order firehose.
     */
    public static final int CH_ALL = CH_ACKS | CH_BALANCES | CH_SETTLEMENTS | CH_SNAPSHOTS;

    /**
     * One encode buffer for every frame. 256 B fitted every v5 frame; the OrderSnapshotBatch (106) carries up to
     * {@link #ORDER_SNAPSHOT_FRAME_CAP} entries of 168 B (7 076 B with headers).
     */
    private static final int BUFFER_CAPACITY = 16 * 1024;

    private final Egress egress;
    /**
     * Whether a read-only query command is currently being dispatched (see the class doc): true makes
     * {@link #onBalanceUpdate} emissions snapshot-reply entries ({@code ORIGIN}) instead of live
     * updates ({@code BROADCAST}). Supplied by the transport boundary, which owns the dispatch.
     */
    private final BooleanSupplier queryReplyContext;
    private final MutableDirectBuffer buffer = new UnsafeBuffer(new byte[BUFFER_CAPACITY]);
    /** {@code OrderEvent.meReason} for an event that is not ME-sourced (the v6 {@code OrderReject.meReason} convention). */
    static final short NOT_ME_SOURCED = 255;
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();

    private final DepositAckEncoder depositAckEncoder = new DepositAckEncoder();
    private final WithdrawAckEncoder withdrawAckEncoder = new WithdrawAckEncoder();
    private final BalanceUpdateEncoder balanceUpdateEncoder = new BalanceUpdateEncoder();
    private final SettlementAppliedEncoder settlementAppliedEncoder = new SettlementAppliedEncoder();
    private final WithdrawRejectEncoder withdrawRejectEncoder = new WithdrawRejectEncoder();
    private final BalanceSnapshotEndEncoder balanceSnapshotEndEncoder = new BalanceSnapshotEndEncoder();
    private final FeedPositionReportEncoder feedPositionReportEncoder = new FeedPositionReportEncoder();
    private final SettleFaultEncoder settleFaultEncoder = new SettleFaultEncoder();
    private final SettleRejectedEncoder settleRejectedEncoder = new SettleRejectedEncoder();
    private final OrderRejectEncoder orderRejectEncoder = new OrderRejectEncoder();
    private final AdminAckEncoder adminAckEncoder = new AdminAckEncoder();
    private final AdmissionStateEncoder admissionStateEncoder = new AdmissionStateEncoder();
    private final OrderAckEncoder orderAckEncoder = new OrderAckEncoder();
    private final OrderEventEncoder orderEventEncoder = new OrderEventEncoder();
    private final MeDispatchEncoder meDispatchEncoder = new MeDispatchEncoder();
    private final DepositRejectEncoder depositRejectEncoder = new DepositRejectEncoder();
    private final ConfigAppliedEncoder configAppliedEncoder = new ConfigAppliedEncoder();
    // order lifecycle
    private final OrderFaultEncoder orderFaultEncoder = new OrderFaultEncoder();
    private final OrderSnapshotBatchEncoder orderSnapshotBatchEncoder = new OrderSnapshotBatchEncoder();
    private final OrderSnapshotEndEncoder orderSnapshotEndEncoder = new OrderSnapshotEndEncoder();
    private final PendingDispatchEndEncoder pendingDispatchEndEncoder = new PendingDispatchEndEncoder();
    // gateway query replies
    private final OrderEventsPageEncoder orderEventsPageEncoder = new OrderEventsPageEncoder();
    private final OrderEventsEndEncoder orderEventsEndEncoder = new OrderEventsEndEncoder();
    private final UserBalancesEncoder userBalancesEncoder = new UserBalancesEncoder();
    private final CoreConfigReportEncoder coreConfigReportEncoder = new CoreConfigReportEncoder();
    /**
     * OrderEventsPage entries per frame: 42 x 192 B + 20 B of headers = 8 084 B. With the cluster egress session header
     * (32 B) that is 8 116 B, inside the 8 160 B one Aeron fragment carries at the default 8 192 B MTU, so the frame is
     * never fragmented. {@code EgressFrameCapTest} recomputes this from the generated lengths.
     */
    public static final int ORDER_EVENTS_FRAME_CAP = 42;
    /**
     * OrderSnapshotBatch (106) entries per frame: 42 x 168 B + 20 B of headers = 7 076 B, one fragment like
     * {@link #ORDER_EVENTS_FRAME_CAP}; the same number for the three order frames on purpose.
     */
    public static final int ORDER_SNAPSHOT_FRAME_CAP = 42;
    private final HoldSnapshotEntryEncoder holdSnapshotEntryEncoder = new HoldSnapshotEntryEncoder();
    private final HoldSnapshotEndEncoder holdSnapshotEndEncoder = new HoldSnapshotEndEncoder();

    /** See {@link LiveBalanceTap}: fed live balance updates; {@code NONE} when no feed is wired. */
    private final LiveBalanceTap liveBalanceTap;

    public CoreEventPublisher(Egress egress, BooleanSupplier queryReplyContext) {
        this(egress, queryReplyContext, LiveBalanceTap.NONE);
    }

    private final CoreConfigReportView config;
    private final com.openexchange.core.infrastructure.routed.MessageHeaderEncoder routedHeader =
            new com.openexchange.core.infrastructure.routed.MessageHeaderEncoder();
    private final com.openexchange.core.infrastructure.routed.CoreConfigReportEncoder routedReport =
            new com.openexchange.core.infrastructure.routed.CoreConfigReportEncoder();
    private final com.openexchange.core.infrastructure.routed.MeDispatchEncoder routedDispatch =
            new com.openexchange.core.infrastructure.routed.MeDispatchEncoder();

    public CoreEventPublisher(Egress egress, BooleanSupplier queryReplyContext, LiveBalanceTap liveBalanceTap) {
        this(egress, queryReplyContext, liveBalanceTap, null);
    }

    public CoreEventPublisher(Egress egress, BooleanSupplier queryReplyContext, LiveBalanceTap liveBalanceTap,
                              CoreConfigReportView config) {
        this.config = config;
        this.egress = egress;
        this.queryReplyContext = queryReplyContext;
        this.liveBalanceTap = liveBalanceTap;
    }

    @Override
    public void onDepositAck(long correlationId, long userId, int assetId, long amount, long newAvailable, boolean duplicate) {
        depositAckEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).userId(userId).assetId(assetId).amount(amount).newAvailable(newAvailable)
                .duplicate(duplicate ? BoolFlag.TRUE : BoolFlag.FALSE);
        flush(depositAckEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onWithdrawAck(long correlationId, long userId, int assetId, long amount, long newAvailable, boolean duplicate) {
        withdrawAckEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).userId(userId).assetId(assetId).amount(amount).newAvailable(newAvailable)
                .duplicate(duplicate ? BoolFlag.TRUE : BoolFlag.FALSE);
        flush(withdrawAckEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    /**
     * Live updates are the shared firehose ({@code BROADCAST}); the same frames streamed as a
     * balance-snapshot reply are for the asker only ({@code ORIGIN}). {@link #queryReplyContext}
     * separates the two — see the class doc. Only the live branch feeds {@link #liveBalanceTap}:
     * snapshot-reply entries must never enter the side-channel feed.
     */
    @Override
    public void onBalanceUpdate(long userId, int assetId, long available, long locked) {
        final boolean queryReply = queryReplyContext.getAsBoolean();
        if (!queryReply) {
            liveBalanceTap.onLiveBalance(userId, assetId, available, locked);
        }
        balanceUpdateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .userId(userId).assetId(assetId).available(available).locked(locked);
        flush(balanceUpdateEncoder.encodedLength(), CH_BALANCES,
                queryReply ? Routing.ORIGIN : Routing.BROADCAST);
    }

    @Override
    public void onSettlementApplied(long tradeId, long buyerUserId, long sellerUserId) {
        settlementAppliedEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .tradeId(tradeId).buyerUserId(buyerUserId).sellerUserId(sellerUserId);
        flush(settlementAppliedEncoder.encodedLength(), CH_SETTLEMENTS, Routing.BROADCAST);
    }

    /**
     * {@code duplicate} (v6) is always FALSE: money commands remember only ACCEPTED decisions, so a reject is never
     * the replay of a stored decision (a refused withdrawal retried under its requestId is decided afresh, and a
     * payload mismatch is a fresh refusal). The field is written on every frame: the scratch buffer is reused, and an
     * unwritten byte would carry the previous frame's leftover.
     */
    @Override
    public void onWithdrawReject(long correlationId, long userId, int assetId, long amount, RejectReason reason) {
        withdrawRejectEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).userId(userId).assetId(assetId).amount(amount).reason(toSbe(reason))
                .duplicate(BoolFlag.FALSE);
        flush(withdrawRejectEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onBalanceSnapshotEnd(long correlationId, int entryCount) {
        balanceSnapshotEndEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).entryCount(entryCount);
        flush(balanceSnapshotEndEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    @Override
    public void onHoldSnapshotEntry(long orderId, long userId, int assetId, long remaining) {
        holdSnapshotEntryEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .orderId(orderId).userId(userId).assetId(assetId).remaining(remaining);
        flush(holdSnapshotEntryEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    @Override
    public void onHoldSnapshotEnd(long correlationId, int entryCount) {
        holdSnapshotEndEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).entryCount(entryCount);
        flush(holdSnapshotEndEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    @Override
    public void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId,
                                     boolean journalEnabled) {
        // the initial tail: what every v1/v2 core reports
        onFeedPositionReport(correlationId, consumePosition, lastAppliedTradeId, journalEnabled, 0L, 0L, false,
                com.openexchange.core.domain.FeedHaltReason.NONE);
    }

    @Override
    public void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId, boolean journalEnabled,
                                     long meEpoch, long lastAppliedJournalSeq, boolean feedHalted,
                                     com.openexchange.core.domain.FeedHaltReason haltReason) {
        feedPositionReportEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).consumePosition(consumePosition)
                .lastAppliedTradeId(lastAppliedTradeId)
                .journalEnabled(journalEnabled ? BoolFlag.TRUE : BoolFlag.FALSE)
                // v7 tail: the FeedState, all zero under v1/v2
                .meEpoch(meEpoch).lastAppliedJournalSeq(lastAppliedJournalSeq)
                .feedHalted(feedHalted ? BoolFlag.TRUE : BoolFlag.FALSE)
                .haltReason(com.openexchange.core.infrastructure.generated.FeedHaltReason.get((short) haltReason.code()));
        flush(feedPositionReportEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onSettleFault(long tradeId, long orderId, long userId, int assetId,
                              long drawnFromAvailable, long uncovered) {
        settleFaultEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .tradeId(tradeId).orderId(orderId).userId(userId).assetId(assetId)
                .drawnFromAvailable(drawnFromAvailable).uncovered(uncovered);
        flush(settleFaultEncoder.encodedLength(), CH_SETTLEMENTS, Routing.BROADCAST);
    }

    @Override
    public void onSettleRejected(long tradeId, int marketId, long journalPosition, SettleRejectReason reason, long detail) {
        settleRejectedEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .tradeId(tradeId).marketId(marketId).journalPosition(journalPosition)
                .reason(toWire(reason)).detail(detail);
        // ORIGIN: the feed session that delivered the refused trade is the one that has to act on it.
        flush(settleRejectedEncoder.encodedLength(), CH_SETTLEMENTS, Routing.ORIGIN);
    }

    private static com.openexchange.core.infrastructure.generated.SettleRejectReason toWire(SettleRejectReason r) {
        switch (r) {
            case UNKNOWN_MARKET:    return com.openexchange.core.infrastructure.generated.SettleRejectReason.UNKNOWN_MARKET;
            case INVALID_PRICE:     return com.openexchange.core.infrastructure.generated.SettleRejectReason.INVALID_PRICE;
            case INVALID_QUANTITY:  return com.openexchange.core.infrastructure.generated.SettleRejectReason.INVALID_QUANTITY;
            case NOTIONAL_OVERFLOW: return com.openexchange.core.infrastructure.generated.SettleRejectReason.NOTIONAL_OVERFLOW;
            case TRADE_GAP:         return com.openexchange.core.infrastructure.generated.SettleRejectReason.TRADE_GAP;
            case INVALID_PARTY:     return com.openexchange.core.infrastructure.generated.SettleRejectReason.INVALID_PARTY;
            case FEED_GAP:          return com.openexchange.core.infrastructure.generated.SettleRejectReason.FEED_GAP;
            case ME_EPOCH_MISMATCH: return com.openexchange.core.infrastructure.generated.SettleRejectReason.ME_EPOCH_MISMATCH;
            case FEED_UNBOUND:      return com.openexchange.core.infrastructure.generated.SettleRejectReason.FEED_UNBOUND;
            default: throw new IllegalArgumentException("unmapped SettleRejectReason " + r);
        }
    }

    @Override
    public void onOrderReject(long correlationId, long requestIdHigh, long requestIdLow, long userId, long orderId,
                              int marketId, int refTemplateId, CoreRejectReason reason, int meReason, long detail,
                              long rejectedAtUs) {
        orderRejectEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).requestIdHigh(requestIdHigh).requestIdLow(requestIdLow)
                .userId(userId).orderId(orderId).marketId(marketId).refTemplateId(refTemplateId)
                .reason(com.openexchange.core.infrastructure.generated.CoreRejectReason.get((short) reason.code()))
                .meReason((short) meReason).detail(detail).rejectedAtUs(rejectedAtUs);
        flush(orderRejectEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onAdminAck(long correlationId, int refTemplateId, AdminResult result, int reason, long configVersion) {
        adminAckEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).refTemplateId(refTemplateId)
                .result(com.openexchange.core.infrastructure.generated.AdminResult.get((short) result.code()))
                .reason((short) reason).configVersion(configVersion);
        flush(adminAckEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onAdmissionState(int marketId, GateState gateState, GateReason gateReason, boolean circuitBreaker,
                                 long atUs, long logPosition, boolean toOrigin) {
        // Single-reason form: OPEN -> 0, SUSPENDED -> 1 << gateReason
        onAdmissionState(marketId, gateState, gateReason, circuitBreaker, atUs, logPosition, toOrigin,
                gateReasonsOf(gateState, gateReason));
    }

    @Override
    public void onAdmissionState(int marketId, GateState gateState, GateReason gateReason, boolean circuitBreaker,
                                 long atUs, long logPosition, boolean toOrigin, int gateReasons) {
        admissionStateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .marketId(marketId)
                .gateState(com.openexchange.core.infrastructure.generated.GateState.get((short) gateState.code()))
                .gateReason(com.openexchange.core.infrastructure.generated.GateReason.get((short) gateReason.code()))
                .circuitBreaker(circuitBreaker ? BoolFlag.TRUE : BoolFlag.FALSE)
                .atUs(atUs).logPosition(logPosition);
        // v7: the D4 bitmask through the generated set encoder
        admissionStateEncoder.gateReasons().clear()
                .admin(bit(gateReasons, GateReason.ADMIN)).retentionBudget(bit(gateReasons, GateReason.RETENTION_BUDGET))
                .bridgeHalt(bit(gateReasons, GateReason.BRIDGE_HALT)).recovery(bit(gateReasons, GateReason.RECOVERY))
                .meCapacity(bit(gateReasons, GateReason.ME_CAPACITY)).genesis(bit(gateReasons, GateReason.GENESIS))
                .applyFault(bit(gateReasons, GateReason.APPLY_FAULT)).meLegLive(bit(gateReasons, GateReason.ME_LEG_LIVE))
                .meBehavior(bit(gateReasons, GateReason.ME_BEHAVIOR));
        flush(admissionStateEncoder.encodedLength(), CH_CONTROL, toOrigin ? Routing.ORIGIN : Routing.BROADCAST);
    }

    private static boolean bit(final int reasons, final GateReason r) {
        return (reasons & (1 << r.code())) != 0;
    }

    /** {@code AdmissionState.gateReasons} for the single-reason gate: 0 when OPEN, else the reason's bit. */
    static int gateReasonsOf(final GateState gateState, final GateReason gateReason) {
        return gateState == GateState.OPEN ? 0 : 1 << gateReason.code();
    }

    @Override
    public void onOrderAck(long correlationId, long requestIdHigh, long requestIdLow, long orderId, long userId, int marketId,
                           OrderStatus status, boolean duplicate, int holdAssetId, long holdAmount, long acceptedAtUs, long eventSeq) {
        throw new UnsupportedOperationException("the engine acks with the v11 quantities (onOrderAck with cumQuoteQty)");
    }

    @Override
    public void onOrderAck(long correlationId, long requestIdHigh, long requestIdLow, long orderId, long userId, int marketId,
                           OrderStatus status, boolean duplicate, int holdAssetId, long holdAmount, long acceptedAtUs, long eventSeq,
                           long filledQty, long remainingQty, long cumQuoteQty) {
        orderAckEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).requestIdHigh(requestIdHigh).requestIdLow(requestIdLow)
                .orderId(orderId).userId(userId).marketId(marketId)
                .status(com.openexchange.core.infrastructure.generated.OrderStatus.get((short) status.code()))
                .duplicate(duplicate ? BoolFlag.TRUE : BoolFlag.FALSE)
                .holdAssetId(holdAssetId).holdAmount(holdAmount).acceptedAtUs(acceptedAtUs).eventSeq(eventSeq)
                // v11: written explicitly into the reused buffer, every call
                .filledQty(filledQty).remainingQty(remainingQty).cumQuoteQty(cumQuoteQty);
        flush(orderAckEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onOrderEvent(long eventSeq, long logPosition, CoreOrderView o, EventKind kind, CoreRejectReason reason,
                             long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs) {
        throw new UnsupportedOperationException("the engine emits order events with the liquidity (v11 onOrderEvent)");
    }

    @Override
    public void onOrderEvent(long eventSeq, long logPosition, CoreOrderView o, EventKind kind, CoreRejectReason reason,
                             long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs, int meReason) {
        throw new UnsupportedOperationException("the engine emits order events with the liquidity (v11 onOrderEvent)");
    }

    @Override
    public void onOrderEvent(long eventSeq, long logPosition, CoreOrderView o, EventKind kind, CoreRejectReason reason,
                             long lastPrice, long lastQty, long tradeId, long holdRemaining, long updatedAtUs, int meReason,
                             int liquidity) {
        // one body encoder for the broadcast and for the replay ring: a replayed record is these bytes
        OrderEventRecordCodec.encode(orderEventEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder), eventSeq, logPosition, o,
                kind, reason, lastPrice, lastQty, tradeId, holdRemaining, updatedAtUs, meReason, liquidity);
        flush(orderEventEncoder.encodedLength(), CH_ORDERS, Routing.BROADCAST);
    }

    @Override
    public void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                             long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                             long quantity, long budget, int timeInForceCode) {
        onMeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, ReleaseScope.UP_TO, 0L);
    }

    @Override
    public void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                             long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                             long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                             long expectedOldRemaining) {
        final int length = encodeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, releaseScope, expectedOldRemaining);
        flush(length, CH_DISPATCH, Routing.BROADCAST);
    }

    /** One 104 frame; v7 fields 15 and 16: {@code releaseScope} 0 unless RELEASE_ID. */
    private int encodeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                                long expectedOldRemaining) {
        if (config != null && config.behaviorVersion() == CoreConfigStateMachine.ROUTED_BEHAVIOR_VERSION) {
            // The read-only catalog is sorted by dense market id. Refuse to emit an unaddressed command.
            final int index = marketId - 1;
            if (index < 0 || index >= config.marketCount() || config.marketId(index) != marketId || config.meEpoch(index) <= 0) {
                throw new IllegalStateException("missing dispatch target for market " + marketId);
            }
            routedDispatch.wrapAndApplyHeader(buffer, 0, routedHeader)
                    .dispatchSeq(dispatchSeq).commandIdHigh(commandIdHigh).commandIdLow(commandIdLow)
                    .kind(com.openexchange.core.infrastructure.routed.DispatchKind.get((short) kind.code()))
                    .userId(userId).omsOrderId(omsOrderId).oldOrderId(oldOrderId).marketId(marketId)
                    .orderType((short) orderTypeCode).side((short) sideCode).price(price).quantity(quantity).budget(budget)
                    .timeInForce((short) timeInForceCode)
                    .releaseScope(kind == DispatchKind.RELEASE_ID && releaseScope == ReleaseScope.ORDER
                            ? com.openexchange.core.infrastructure.routed.ReleaseScope.ORDER
                            : com.openexchange.core.infrastructure.routed.ReleaseScope.UP_TO)
                    .expectedOldRemaining(expectedOldRemaining).meEpoch(config.meEpoch(index));
            return routedDispatch.encodedLength();
        }
        meDispatchEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .dispatchSeq(dispatchSeq).commandIdHigh(commandIdHigh).commandIdLow(commandIdLow)
                .kind(com.openexchange.core.infrastructure.generated.DispatchKind.get((short) kind.code()))
                .userId(userId).omsOrderId(omsOrderId).oldOrderId(oldOrderId).marketId(marketId)
                .orderType((short) orderTypeCode).side((short) sideCode).price(price).quantity(quantity).budget(budget)
                .timeInForce((short) timeInForceCode)
                .releaseScope(kind == DispatchKind.RELEASE_ID && releaseScope == ReleaseScope.ORDER
                        ? com.openexchange.core.infrastructure.generated.ReleaseScope.ORDER
                        : com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO)
                .expectedOldRemaining(expectedOldRemaining);
        return meDispatchEncoder.encodedLength();
    }

    @Override
    public void onDepositReject(long correlationId, long requestIdHigh, long requestIdLow, long userId, int assetId, long amount,
                                RejectReason reason) {
        depositRejectEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).requestIdHigh(requestIdHigh).requestIdLow(requestIdLow)
                .userId(userId).assetId(assetId).amount(amount).reason(toSbe(reason));
        flush(depositRejectEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
    }

    @Override
    public void onConfigApplied(ConfigKind kind, int marketId, long configVersion, long logPosition) {
        configAppliedEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .kind(com.openexchange.core.infrastructure.generated.ConfigKind.get((short) kind.code()))
                .marketId(marketId).configVersion(configVersion).logPosition(logPosition);
        flush(configAppliedEncoder.encodedLength(), CH_CONTROL, Routing.BROADCAST);
    }

    // ---- ----

    @Override
    public void onOrderFault(OrderFaultKind kind, long orderId, long userId, int marketId, long tradeId, long amount, long logPosition) {
        orderFaultEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .kind(com.openexchange.core.infrastructure.generated.OrderFaultKind.get((short) kind.code()))
                .orderId(orderId).userId(userId).marketId(marketId).tradeId(tradeId).amount(amount).logPosition(logPosition);
        flush(orderFaultEncoder.encodedLength(), CH_CONTROL, Routing.BROADCAST);
    }

    @Override
    public void onOrderSnapshotBatch(long correlationId, CoreOrderView[] page, int count) {
        for (int from = 0; from < count; from += ORDER_SNAPSHOT_FRAME_CAP) {
            final int n = Math.min(ORDER_SNAPSHOT_FRAME_CAP, count - from);
            // v11: the request's correlationId on every chunk, each entry's cumQuoteQty
            final OrderSnapshotBatchEncoder.OrdersEncoder g = orderSnapshotBatchEncoder
                    .wrapAndApplyHeader(buffer, 0, headerEncoder).correlationId(correlationId).ordersCount(n);
            for (int i = 0; i < n; i++) {
                final CoreOrderView o = page[from + i];
                g.next().orderId(o.orderId()).userId(o.userId()).marketId(o.marketId())
                        .status(com.openexchange.core.infrastructure.generated.OrderStatus.get((short) o.statusCode()))
                        .side(com.openexchange.core.infrastructure.generated.Side.get((short) o.sideCode()))
                        .orderType(com.openexchange.core.infrastructure.generated.OrderType.get((short) o.orderTypeCode()))
                        .timeInForce(com.openexchange.core.infrastructure.generated.TimeInForce.get((short) o.timeInForceCode()))
                        .price(o.price()).quantity(o.quantity()).filledQty(o.filledQty()).remainingQty(o.remainingQty())
                        .stopPrice(o.stopPrice()).displayQty(o.displayQty()).expiresAtUs(o.expiresAtUs())
                        .holdAssetId(o.holdAssetId()).holdAmount(o.holdAmount())
                        .clientOrderIdHigh(o.clientOrderIdHigh()).clientOrderIdLow(o.clientOrderIdLow())
                        .meOrderId(o.meOrderId()).trailingArm(o.trailingArmPrice()).hiddenQty(o.hiddenQty())
                        .sliceSeq(o.sliceSeq()).budget(o.budget()).createdAtUs(o.createdAtUs()).updatedAtUs(o.updatedAtUs())
                        .cumQuoteQty(o.cumQuoteQty());
            }
            flush(orderSnapshotBatchEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
        }
    }

    @Override
    public void onOrderSnapshotEnd(long correlationId, int entryCount, long nextOrderId, long asOfLogPosition) {
        orderSnapshotEndEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).entryCount(entryCount).nextOrderId(nextOrderId).asOfLogPosition(asOfLogPosition);
        flush(orderSnapshotEndEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    @Override
    public void onPendingDispatchEnd(long correlationId, int count, long headDispatchSeq) {
        pendingDispatchEndEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).count(count).headDispatchSeq(headDispatchSeq);
        flush(pendingDispatchEndEncoder.encodedLength(), CH_DISPATCH, Routing.ORIGIN);
    }

    @Override
    public void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                  long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                  long quantity, long budget, int timeInForceCode) {
        onMeDispatchReply(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, ReleaseScope.UP_TO, 0L);
    }

    @Override
    public void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                  long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                  long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                                  long expectedOldRemaining) {
        final int length = encodeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, releaseScope, expectedOldRemaining);
        flush(length, CH_DISPATCH, Routing.ORIGIN);
    }

    // ---- gateway query replies (all ORIGIN) ----

    @Override
    public void onOrderEventsPage(long correlationId, OrderEventRecords records, long firstEventSeq, int count) {
        for (int from = 0; from < count; from += ORDER_EVENTS_FRAME_CAP) {
            final int n = Math.min(ORDER_EVENTS_FRAME_CAP, count - from);
            orderEventsPageEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder).correlationId(correlationId);
            final OrderEventsPageEncoder.EventsEncoder g = orderEventsPageEncoder.eventsCount(n);
            for (int i = 0; i < n; i++) {
                final int at = orderEventsPageEncoder.limit(); // where next() places this entry
                g.next();
                records.copyRecord(firstEventSeq + from + i, buffer, at);
            }
            flush(orderEventsPageEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
        }
    }

    @Override
    public void onOrderEventsEnd(long correlationId, int count, long firstAvailableSeq, long lastSeq, long nextFromSeq,
                                 long genesisId) {
        orderEventsEndEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).count(count).firstAvailableSeq(firstAvailableSeq).lastSeq(lastSeq)
                .nextFromSeq(nextFromSeq).genesisId(genesisId);
        flush(orderEventsEndEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    @Override
    public void onUserBalances(long correlationId, long userId, boolean known, long asOfLogPosition, Account account) {
        userBalancesEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).userId(userId).known(known ? BoolFlag.TRUE : BoolFlag.FALSE)
                .asOfLogPosition(asOfLogPosition);
        int lines = 0;
        if (account != null) {
            for (int assetId = 0; assetId < account.assetCount(); assetId++) {
                if (account.available(assetId) != 0L || account.locked(assetId) != 0L) {
                    lines++;
                }
            }
        }
        final UserBalancesEncoder.BalancesEncoder g = userBalancesEncoder.balancesCount(lines);
        if (account != null) {
            for (int assetId = 0; assetId < account.assetCount(); assetId++) {
                final long available = account.available(assetId);
                final long locked = account.locked(assetId);
                if (available != 0L || locked != 0L) {
                    g.next().assetId(assetId).available(available).locked(locked);
                }
            }
        }
        flush(userBalancesEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    @Override
    public void onCoreConfigReport(long correlationId, CoreConfigReportView r, long asOfLogPosition) {
        if (r.behaviorVersion() == CoreConfigStateMachine.ROUTED_BEHAVIOR_VERSION) {
            routedReport(correlationId, r, asOfLogPosition);
            return;
        }
        coreConfigReportEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).configVersion(r.configVersion()).behaviorVersion(r.behaviorVersion())
                .limitsVersion(r.limitsVersion()).requestTtlMs(r.requestTtlMs()).requestPerUserCap(r.requestPerUserCap())
                .orderEventRingCapacity(r.orderEventRingCapacity())
                .gateState(com.openexchange.core.infrastructure.generated.GateState.get((short) r.gateStateCode()))
                .asOfLogPosition(asOfLogPosition).genesisId(r.genesisId())
                .maxWireVersion((int) r.maxWireVersion());
        // the reason sets are written as their raw bitmask: one bit per GateReason value, exactly the engine's set
        buffer.putInt(MessageHeaderEncoder.ENCODED_LENGTH + CoreConfigReportEncoder.gateReasonsEncodingOffset(), r.gateReasons(),
                java.nio.ByteOrder.LITTLE_ENDIAN);
        final int markets = r.marketCount();
        final CoreConfigReportEncoder.MarketsEncoder m = coreConfigReportEncoder.marketsCount(markets);
        for (int i = 0; i < markets; i++) {
            final int at = coreConfigReportEncoder.limit(); // where next() places this entry
            m.next().marketId(r.marketId(i)).symbol(r.symbol(i)).baseAssetId(r.baseAssetId(i)).quoteAssetId(r.quoteAssetId(i))
                    .tickSize(r.tickSize(i)).minPrice(r.minPrice(i)).maxPrice(r.maxPrice(i)).lotSize(r.lotSize(i))
                    .minQuantity(r.minQuantity(i)).maxQuantity(r.maxQuantity(i)).minNotional(r.minNotional(i))
                    .maxNotional(r.maxNotional(i)).riskConfigVersion(r.riskConfigVersion(i))
                    .gateState(com.openexchange.core.infrastructure.generated.GateState.get((short) r.marketGateStateCode(i)))
                    .circuitBreaker(r.circuitBreaker(i) ? BoolFlag.TRUE : BoolFlag.FALSE);
            buffer.putInt(at + CoreConfigReportEncoder.MarketsEncoder.gateReasonsEncodingOffset(), r.marketGateReasons(i),
                    java.nio.ByteOrder.LITTLE_ENDIAN);
        }
        final int assets = r.assetCount();
        final CoreConfigReportEncoder.AssetsEncoder a = coreConfigReportEncoder.assetsCount(assets);
        for (int i = 0; i < assets; i++) {
            a.next().assetId(r.assetId(i)).code(r.assetCode(i)).scale((short) r.assetScale(i));
        }
        flush(coreConfigReportEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    private void routedReport(long correlationId, CoreConfigReportView r, long asOfLogPosition) {
        routedReport.wrapAndApplyHeader(buffer, 0, routedHeader)
                .correlationId(correlationId).configVersion(r.configVersion()).behaviorVersion(r.behaviorVersion())
                .limitsVersion(r.limitsVersion()).requestTtlMs(r.requestTtlMs()).requestPerUserCap(r.requestPerUserCap())
                .orderEventRingCapacity(r.orderEventRingCapacity())
                .gateState(com.openexchange.core.infrastructure.routed.GateState.get((short) r.gateStateCode()))
                .asOfLogPosition(asOfLogPosition).genesisId(r.genesisId())
                .maxWireVersion((int) r.maxWireVersion());
        // the reason sets are written as their raw bitmask: one bit per GateReason value, exactly the engine's set
        buffer.putInt(MessageHeaderEncoder.ENCODED_LENGTH + com.openexchange.core.infrastructure.routed.CoreConfigReportEncoder.gateReasonsEncodingOffset(), r.gateReasons(),
                java.nio.ByteOrder.LITTLE_ENDIAN);
        final int markets = r.marketCount();
        final com.openexchange.core.infrastructure.routed.CoreConfigReportEncoder.MarketsEncoder m = routedReport.marketsCount(markets);
        for (int i = 0; i < markets; i++) {
            final int at = routedReport.limit(); // where next() places this entry
            m.next().marketId(r.marketId(i)).symbol(r.symbol(i)).baseAssetId(r.baseAssetId(i)).quoteAssetId(r.quoteAssetId(i))
                    .tickSize(r.tickSize(i)).minPrice(r.minPrice(i)).maxPrice(r.maxPrice(i)).lotSize(r.lotSize(i))
                    .minQuantity(r.minQuantity(i)).maxQuantity(r.maxQuantity(i)).minNotional(r.minNotional(i))
                    .maxNotional(r.maxNotional(i)).riskConfigVersion(r.riskConfigVersion(i))
                    .gateState(com.openexchange.core.infrastructure.routed.GateState.get((short) r.marketGateStateCode(i)))
                    .circuitBreaker(r.circuitBreaker(i) ? com.openexchange.core.infrastructure.routed.BoolFlag.TRUE : com.openexchange.core.infrastructure.routed.BoolFlag.FALSE).meEpoch(r.meEpoch(i));
            buffer.putInt(at + com.openexchange.core.infrastructure.routed.CoreConfigReportEncoder.MarketsEncoder.gateReasonsEncodingOffset(), r.marketGateReasons(i),
                    java.nio.ByteOrder.LITTLE_ENDIAN);
        }
        final int assets = r.assetCount();
        final com.openexchange.core.infrastructure.routed.CoreConfigReportEncoder.AssetsEncoder a = routedReport.assetsCount(assets);
        for (int i = 0; i < assets; i++) {
            a.next().assetId(r.assetId(i)).code(r.assetCode(i)).scale((short) r.assetScale(i));
        }
        flush(routedReport.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    private void flush(int bodyLength, int channel, Routing routing) {
        egress.emit(buffer, 0, MessageHeaderEncoder.ENCODED_LENGTH + bodyLength, channel, routing);
    }

    private static com.openexchange.core.infrastructure.generated.RejectReason toSbe(RejectReason r) {
        switch (r) {
            case NONE:               return com.openexchange.core.infrastructure.generated.RejectReason.NONE;
            case INSUFFICIENT_FUNDS: return com.openexchange.core.infrastructure.generated.RejectReason.INSUFFICIENT_FUNDS;
            case INVALID_AMOUNT:     return com.openexchange.core.infrastructure.generated.RejectReason.INVALID_AMOUNT;
            case UNKNOWN_HOLD:       return com.openexchange.core.infrastructure.generated.RejectReason.UNKNOWN_HOLD;
            case BALANCE_OVERFLOW:   return com.openexchange.core.infrastructure.generated.RejectReason.BALANCE_OVERFLOW;
            case REQUEST_ID_MISMATCH: return com.openexchange.core.infrastructure.generated.RejectReason.REQUEST_ID_MISMATCH;
            // Mapped exhaustively above; a new reason without a wire value must fail loudly here, never
            // decode as "accepted" (NONE), which is the silent-wrong-value class of bug.
            default: throw new IllegalArgumentException("unmapped RejectReason " + r);
        }
    }
}
