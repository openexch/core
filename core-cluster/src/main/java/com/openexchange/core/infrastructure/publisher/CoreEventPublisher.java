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
import com.openexchange.core.domain.HaltState;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.domain.ExchangeHoldView;
import com.openexchange.core.domain.StartCheckView;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.AccountLock;
import com.openexchange.core.domain.CoreConfigReportView;
import com.openexchange.core.domain.OrderEventRecords;
import com.openexchange.core.infrastructure.generated.AccountLockReason;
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
import com.openexchange.core.infrastructure.generated.LedgerPageEncoder;
import com.openexchange.core.infrastructure.generated.HaltStateEncoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndEncoder;
import com.openexchange.core.infrastructure.generated.MeDispatchEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventEncoder;
import com.openexchange.core.infrastructure.generated.AdmissionStateEncoder;
import com.openexchange.core.infrastructure.generated.ExchangeHoldStateEncoder;
import com.openexchange.core.infrastructure.generated.StartCheckStateEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectEncoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateEncoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.DepositAckEncoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SettleFaultEncoder;
import com.openexchange.core.infrastructure.generated.SettleRejectedEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawAckEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawRejectEncoder;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.util.function.IntFunction;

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
 * while genuinely shared streams (live balance updates, settlement faults) are {@code BROADCAST}. The
 * classification lives here, next to the channel classification, because this is the only class that
 * knows which encoder it just used; the publisher stays transport-free — it signals <em>intent</em>,
 * and the transport resolves which session the origin actually is.</p>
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

    // Egress channels. These mirror the EgressChannels bit set in money-schema.xml and are the unit a
    // session subscribes to. Classification lives here because this is the only class that knows which
    // encoder it just used; the engine stays free of transport concepts.
    /** Responses to the client's own commands: acks, rejects, feed position. */
    public static final int CH_ACKS = 1;
    /** The BalanceUpdate firehose: one frame per changed (user, asset) line. */
    public static final int CH_BALANCES = 1 << 1;
    /** SettleFault. */
    public static final int CH_SETTLEMENTS = 1 << 2;
    /** Snapshot streams and their terminators. */
    public static final int CH_SNAPSHOTS = 1 << 3;
    /** v6: OrderEvent / OrderEventBatch (gateways). */
    public static final int CH_ORDERS = 1 << 4;
    /** v6: MeDispatch / MeDispatchBatch (forwarder sessions). */
    public static final int CH_DISPATCH = 1 << 5;
    /** v6: AdmissionState (gate and breaker changes). */
    public static final int CH_CONTROL = 1 << 6;
    // A session that never registers receives no broadcast (SessionEgressQueue); who may receive
    // which broadcast is BroadcastScope's (class entitlement and user scope).

    /**
     * One encode buffer for every frame. 256 B fitted every v5 frame; the OrderSnapshotBatch (106) carries up to
     * {@link #ORDER_SNAPSHOT_FRAME_CAP} entries of 168 B (7 076 B with headers).
     */
    private static final int BUFFER_CAPACITY = 16 * 1024;

    /** The money schema version this class writes. A later version gets a writer of its own; this one never moves. */
    public static final int VERSION = 15;

    static {
        if (MessageHeaderEncoder.SCHEMA_VERSION != VERSION) {
            throw new ExceptionInInitializerError("the money codecs are version " + MessageHeaderEncoder.SCHEMA_VERSION
                    + ", this writer is version " + VERSION);
        }
    }

    private final Egress egress;
    private final MutableDirectBuffer buffer = new UnsafeBuffer(new byte[BUFFER_CAPACITY]);
    /** The egress writers of this build by money schema version, over one transport. An unknown version is refused. */
    public static IntFunction<CoreEventSink> writers(final Egress egress) {
        final CoreEventPublisher v15 = new CoreEventPublisher(egress);
        return version -> {
            if (version != VERSION) {
                throw new IllegalStateException("no egress writer for money schema version " + version);
            }
            return v15;
        };
    }

    /** {@code OrderEvent.meReason} for an event that is not ME-sourced (the v6 {@code OrderReject.meReason} convention). */
    static final short NOT_ME_SOURCED = 255;
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();

    private final DepositAckEncoder depositAckEncoder = new DepositAckEncoder();
    private final WithdrawAckEncoder withdrawAckEncoder = new WithdrawAckEncoder();
    private final BalanceUpdateEncoder balanceUpdateEncoder = new BalanceUpdateEncoder();
    private final WithdrawRejectEncoder withdrawRejectEncoder = new WithdrawRejectEncoder();
    private final LedgerPageEncoder ledgerPageEncoder = new LedgerPageEncoder();
    private final LedgerPageEndEncoder ledgerPageEndEncoder = new LedgerPageEndEncoder();
    private final LedgerFrame ledgerFrame = new LedgerFrame();
    private final FeedPositionReportEncoder feedPositionReportEncoder = new FeedPositionReportEncoder();
    private final SettleFaultEncoder settleFaultEncoder = new SettleFaultEncoder();
    private final SettleRejectedEncoder settleRejectedEncoder = new SettleRejectedEncoder();
    private final OrderRejectEncoder orderRejectEncoder = new OrderRejectEncoder();
    private final AdminAckEncoder adminAckEncoder = new AdminAckEncoder();
    private final com.openexchange.core.infrastructure.generated.ReferencePriceAckEncoder referencePriceAckEncoder =
            new com.openexchange.core.infrastructure.generated.ReferencePriceAckEncoder();
    private final AdmissionStateEncoder admissionStateEncoder = new AdmissionStateEncoder();
    private final HaltStateEncoder haltStateEncoder = new HaltStateEncoder();
    private final StartCheckStateEncoder startCheckStateEncoder = new StartCheckStateEncoder();
    private final ExchangeHoldStateEncoder exchangeHoldStateEncoder = new ExchangeHoldStateEncoder();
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

    public CoreEventPublisher(Egress egress) {
        this.egress = egress;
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

    @Override
    public void onBalanceUpdate(long userId, int assetId, long available, long locked) {
        balanceUpdateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .userId(userId).assetId(assetId).available(available).locked(locked);
        flush(balanceUpdateEncoder.encodedLength(), CH_BALANCES, Routing.BROADCAST);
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
    public void onLedgerUser(final long correlationId, final Account account, final int balances, final int holds) {
        ledgerFrame.user(correlationId, account, balances, holds);
    }

    @Override
    public void onLedgerPageEnd(final long correlationId, final int users, final int balances, final int holds,
                                final long nextUserId, final long asOfLogPosition, final long ledgerChangedAt,
                                final long consumePosition, final long lastAppliedTradeId, final long journalSeq) {
        ledgerFrame.send();
        ledgerPageEndEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).users(users).balances(balances).holds(holds).nextUserId(nextUserId)
                .asOfLogPosition(asOfLogPosition).ledgerChangedAt(ledgerChangedAt).consumePosition(consumePosition)
                .lastAppliedTradeId(lastAppliedTradeId).journalSeq(journalSeq);
        flush(ledgerPageEndEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
    }

    /** The longest LedgerPage (121) frame: one Aeron fragment at the default MTU with the cluster session header (32 B). */
    public static final int LEDGER_FRAME_MAX = 8_160 - 32;

    /** Collects the rows of a ledger page and sends them, a full frame at a time. One page is written at a time. */
    private final class LedgerFrame {
        private static final int EMPTY = MessageHeaderEncoder.ENCODED_LENGTH + LedgerPageEncoder.BLOCK_LENGTH + 3 * 4;
        private static final int ROWS = LEDGER_FRAME_MAX / 16;

        private final long[] userIds = new long[ROWS];
        private final int[] userBalances = new int[ROWS];
        private final int[] userHolds = new int[ROWS];
        private final long[][] balance = new long[4][ROWS];
        private final long[][] hold = new long[4][ROWS];
        private long correlationId;
        private long userId;
        private int users;
        private int balances;
        private int holds;
        private int length = EMPTY;

        void user(final long correlationId, final Account account, final int balanceCount, final int holdCount) {
            this.correlationId = correlationId;
            userId = account.userId();
            room(LedgerPageEncoder.UsersEncoder.sbeBlockLength());
            userIds[users] = userId;
            userBalances[users] = balanceCount;
            userHolds[users++] = holdCount;
            account.forEachNonZeroBalance(this::balance);
            account.forEachHoldByOrderId(this::hold);
        }

        private void balance(final int assetId, final long available, final long locked) {
            room(LedgerPageEncoder.BalancesEncoder.sbeBlockLength());
            put(balance, balances++, userId, assetId, available, locked);
        }

        private void hold(final long orderId, final int assetId, final long remaining) {
            room(LedgerPageEncoder.HoldsEncoder.sbeBlockLength());
            put(hold, holds++, orderId, userId, assetId, remaining);
        }

        private static void put(final long[][] rows, final int i, final long a, final long b, final long c, final long d) {
            rows[0][i] = a;
            rows[1][i] = b;
            rows[2][i] = c;
            rows[3][i] = d;
        }

        private void room(final int entry) {
            if (length + entry > LEDGER_FRAME_MAX) {
                send();
            }
            length += entry;
        }

        void send() {
            if (length == EMPTY) {
                return;
            }
            ledgerPageEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder).correlationId(correlationId);
            final LedgerPageEncoder.UsersEncoder u = ledgerPageEncoder.usersCount(users);
            for (int i = 0; i < users; i++) {
                u.next().userId(userIds[i]).balances(userBalances[i]).holds(userHolds[i]);
            }
            final LedgerPageEncoder.BalancesEncoder b = ledgerPageEncoder.balancesCount(balances);
            for (int i = 0; i < balances; i++) {
                b.next().userId(balance[0][i]).assetId((int) balance[1][i]).available(balance[2][i]).locked(balance[3][i]);
            }
            final LedgerPageEncoder.HoldsEncoder h = ledgerPageEncoder.holdsCount(holds);
            for (int i = 0; i < holds; i++) {
                h.next().orderId(hold[0][i]).userId(hold[1][i]).assetId((int) hold[2][i]).remaining(hold[3][i]);
            }
            flush(ledgerPageEncoder.encodedLength(), CH_SNAPSHOTS, Routing.ORIGIN);
            users = 0;
            balances = 0;
            holds = 0;
            length = EMPTY;
        }
    }

    @Override
    public void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId,
                                     boolean journalEnabled) {
        // the initial tail: what every v1/v2 core reports
        onFeedPositionReport(correlationId, consumePosition, lastAppliedTradeId, journalEnabled, 0L, 0L, false,
                com.openexchange.core.domain.FeedHaltReason.NONE, 0L, 0L, 0L, 0L);
    }

    @Override
    public void onFeedPositionReport(long correlationId, long consumePosition, long lastAppliedTradeId, boolean journalEnabled,
                                     long meEpoch, long lastAppliedJournalSeq, boolean feedHalted,
                                     com.openexchange.core.domain.FeedHaltReason haltReason, long differingDuplicates,
                                     long lastDifferingDuplicateSeq, long lastDifferingDuplicateIdentity,
                                     long lastComparableJournalSeq) {
        feedPositionReportEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).consumePosition(consumePosition)
                .lastAppliedTradeId(lastAppliedTradeId)
                .journalEnabled(journalEnabled ? BoolFlag.TRUE : BoolFlag.FALSE)
                // v7 tail: the FeedState, all zero under v1/v2
                .meEpoch(meEpoch).lastAppliedJournalSeq(lastAppliedJournalSeq)
                .feedHalted(feedHalted ? BoolFlag.TRUE : BoolFlag.FALSE)
                .haltReason(com.openexchange.core.infrastructure.generated.FeedHaltReason.get((short) haltReason.code()))
                .differingDuplicates(differingDuplicates).lastDifferingDuplicateSeq(lastDifferingDuplicateSeq)
                .lastDifferingDuplicateIdentity(lastDifferingDuplicateIdentity)
                .lastComparableJournalSeq(lastComparableJournalSeq);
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
            case LANE_DIFFERS:      return com.openexchange.core.infrastructure.generated.SettleRejectReason.LANE_DIFFERS;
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
    public void onAdmissionState(int marketId, GateState gateState, GateReason gateReason, HaltedBy haltedBy,
                                 long atUs, long logPosition, boolean toOrigin, int gateReasons) {
        admissionStateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .marketId(marketId)
                .gateState(com.openexchange.core.infrastructure.generated.GateState.get((short) gateState.code()))
                .gateReason(com.openexchange.core.infrastructure.generated.GateReason.get((short) gateReason.code()))
                .circuitBreaker(haltedBy != HaltedBy.NONE ? BoolFlag.TRUE : BoolFlag.FALSE)
                .haltedBy(toSbe(haltedBy))
                .atUs(atUs).logPosition(logPosition);
        // v7: the D4 bitmask through the generated set encoder
        admissionStateEncoder.gateReasons().clear()
                .admin(bit(gateReasons, GateReason.ADMIN)).retentionBudget(bit(gateReasons, GateReason.RETENTION_BUDGET))
                .bridgeHalt(bit(gateReasons, GateReason.BRIDGE_HALT)).recovery(bit(gateReasons, GateReason.RECOVERY))
                .meCapacity(bit(gateReasons, GateReason.ME_CAPACITY)).genesis(bit(gateReasons, GateReason.GENESIS))
                .applyFault(bit(gateReasons, GateReason.APPLY_FAULT)).meLegLive(bit(gateReasons, GateReason.ME_LEG_LIVE))
                .meBehavior(bit(gateReasons, GateReason.ME_BEHAVIOR))
                .startCheck(bit(gateReasons, GateReason.START_CHECK)).coreBehind(bit(gateReasons, GateReason.CORE_BEHIND))
                .matchBehind(bit(gateReasons, GateReason.MATCH_BEHIND))
                .bookPending(bit(gateReasons, GateReason.BOOK_PENDING)).noMatching(bit(gateReasons, GateReason.NO_MATCHING))
                .exchangeHeld(bit(gateReasons, GateReason.EXCHANGE_HELD))
                .exchangeSealed(bit(gateReasons, GateReason.EXCHANGE_SEALED))
                .cancelsOnly(bit(gateReasons, GateReason.CANCELS_ONLY));
        flush(admissionStateEncoder.encodedLength(), CH_CONTROL, toOrigin ? Routing.ORIGIN : Routing.BROADCAST);
    }

    @Override
    public void onStartCheckState(final StartCheckView v, final long atUs, final long logPosition, final boolean toOrigin) {
        startCheckStateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder).atUs(atUs).logPosition(logPosition);
        startCheckStateEncoder.openParts().clear().match((v.openParts() & StartCheckView.PART_MATCH) != 0)
                .money((v.openParts() & StartCheckView.PART_MONEY) != 0)
                .operatorPass((v.openParts() & StartCheckView.PART_OPERATOR) != 0);
        startCheckStateEncoder.olderParts().clear().match((v.olderParts() & StartCheckView.PART_MATCH) != 0)
                .money((v.olderParts() & StartCheckView.PART_MONEY) != 0);
        startCheckStateEncoder.checksDropped(v.checksDropped() ? BoolFlag.TRUE : BoolFlag.FALSE)
                .behindCause(com.openexchange.core.infrastructure.generated.CoreBehindCause.get(
                        (short) v.behindCause().code()))
                .behindSeq(v.behindSeq()).behindOrderId(v.behindOrderId()).behindSinceUs(v.behindSinceUs());
        final StartCheckStateEncoder.ChecksEncoder checks = startCheckStateEncoder.checksCount(v.openChecks());
        for (int i = 0; i < v.openChecks(); i++) {
            checks.next().term(v.checkTerm(i)).checkTimeUs(v.checkTimeUs(i));
        }
        flush(startCheckStateEncoder.encodedLength(), CH_CONTROL, toOrigin ? Routing.ORIGIN : Routing.BROADCAST);
    }

    @Override
    public void onHaltState(final long correlationId, final HaltState s, final long asOfLogPosition) {
        haltStateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder).correlationId(correlationId)
                .asOfLogPosition(asOfLogPosition).feedCursor(s.feedCursor())
                .latchReason(com.openexchange.core.infrastructure.generated.FeedHaltReason.get((short) s.latchReason().code()))
                .latchExpectedSeq(s.latchExpectedSeq()).latchSeenSeq(s.latchSeenSeq()).skipSeq(s.skipSeq())
                .skipTradeId(s.skipTradeId()).latchLogPosition(s.latchLogPosition())
                .gapOverflow(s.gapOverflow() ? BoolFlag.TRUE : BoolFlag.FALSE).overflowExpectedSeq(s.overflowExpectedSeq())
                .overflowSeenSeq(s.overflowSeenSeq())
                .checksDropped(s.checksDropped() ? BoolFlag.TRUE : BoolFlag.FALSE).matchHead(s.matchHead())
                .moneyAnswered(s.moneyAnswered() ? BoolFlag.TRUE : BoolFlag.FALSE)
                .behindCause(com.openexchange.core.infrastructure.generated.CoreBehindCause.get(
                        (short) s.behindCause().code()))
                .unreadHead(s.unreadHead()).gaveUpHead(s.gaveUpHead()).gaveUpCursor(s.gaveUpCursor()).gaveUpAtUs(s.gaveUpAtUs());
        // as in the config report: the raw bitmask, one bit per GateReason value
        buffer.putInt(MessageHeaderEncoder.ENCODED_LENGTH + HaltStateEncoder.gateReasonsEncodingOffset(), s.gateReasons(),
                java.nio.ByteOrder.LITTLE_ENDIAN);
        haltStateEncoder.openParts().clear().match((s.openParts() & StartCheckView.PART_MATCH) != 0)
                .money((s.openParts() & StartCheckView.PART_MONEY) != 0)
                .operatorPass((s.openParts() & StartCheckView.PART_OPERATOR) != 0);
        haltStateEncoder.olderParts().clear().match((s.olderParts() & StartCheckView.PART_MATCH) != 0)
                .money((s.olderParts() & StartCheckView.PART_MONEY) != 0);
        final HaltStateEncoder.GapsEncoder gaps = haltStateEncoder.gapsCount(s.gaps().size());
        for (final HaltState.Gap g : s.gaps()) {
            gaps.next().bridgeIdentity(g.bridgeIdentity()).expectedSeq(g.expectedSeq()).seenSeq(g.seenSeq())
                    .logPosition(g.logPosition());
        }
        final HaltStateEncoder.ChecksEncoder checks = haltStateEncoder.checksCount(s.checks().size());
        for (final HaltState.Check c : s.checks()) {
            checks.next().term(c.term()).checkTimeUs(c.checkTimeUs()).feedCursor(c.feedCursor()).moneySeq(c.moneySeq());
        }
        flush(haltStateEncoder.encodedLength(), CH_CONTROL, Routing.ORIGIN);
    }

    @Override
    public void onExchangeHoldState(final long correlationId, final ExchangeHoldView v, final long logPosition,
                                    final boolean toOrigin) {
        exchangeHoldStateEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId)
                .state(com.openexchange.core.infrastructure.generated.ExchangeState.get((short) v.state().code()))
                .restoreId(v.restoreId()).lastLiftedRestoreId(v.lastLiftedRestoreId()).successorBranch(v.successorBranch())
                .heldAtUs(v.heldAtUs()).heldLogPosition(v.heldLogPosition()).heldMoneySeq(v.heldMoneySeq())
                .sealedAtUs(v.sealedAtUs()).sealedLogPosition(v.sealedLogPosition()).sealedMoneySeq(v.sealedMoneySeq())
                .moneySeq(v.moneySeq()).feedCursor(v.feedCursor())
                .pendingCommands(v.pendingCommands()).pendingReleases(v.pendingReleases())
                .asOfLogPosition(logPosition);
        final int body = MessageHeaderEncoder.ENCODED_LENGTH;
        buffer.putInt(body + ExchangeHoldStateEncoder.missingEncodingOffset(), v.missing(), java.nio.ByteOrder.LITTLE_ENDIAN);
        buffer.putInt(body + ExchangeHoldStateEncoder.acceptedMissingEncodingOffset(), v.acceptedMissing(),
                java.nio.ByteOrder.LITTLE_ENDIAN);
        flush(exchangeHoldStateEncoder.encodedLength(), toOrigin ? CH_ACKS : CH_CONTROL,
                toOrigin ? Routing.ORIGIN : Routing.BROADCAST);
    }

    private static boolean bit(final int reasons, final GateReason r) {
        return (reasons & (1 << r.code())) != 0;
    }

    private static com.openexchange.core.infrastructure.generated.HaltedBy toSbe(final HaltedBy haltedBy) {
        return com.openexchange.core.infrastructure.generated.HaltedBy.get((short) haltedBy.code());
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
                sideCode, price, quantity, budget, timeInForceCode, ReleaseScope.UP_TO, 0L, 0L);
    }

    @Override
    public void onMeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                             long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                             long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                             long expectedOldRemaining, long executeBeforeUs) {
        encodeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, releaseScope, expectedOldRemaining, executeBeforeUs);
        flush(meDispatchEncoder.encodedLength(), CH_DISPATCH, Routing.BROADCAST);
    }

    /** One 104 frame; v7 fields 15 and 16: {@code releaseScope} 0 unless RELEASE_ID. */
    private void encodeDispatch(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                                long expectedOldRemaining, long executeBeforeUs) {
        meDispatchEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .dispatchSeq(dispatchSeq).commandIdHigh(commandIdHigh).commandIdLow(commandIdLow)
                .kind(com.openexchange.core.infrastructure.generated.DispatchKind.get((short) kind.code()))
                .userId(userId).omsOrderId(omsOrderId).oldOrderId(oldOrderId).marketId(marketId)
                .orderType((short) orderTypeCode).side((short) sideCode).price(price).quantity(quantity).budget(budget)
                .timeInForce((short) timeInForceCode)
                .releaseScope(kind == DispatchKind.RELEASE_ID && releaseScope == ReleaseScope.ORDER
                        ? com.openexchange.core.infrastructure.generated.ReleaseScope.ORDER
                        : com.openexchange.core.infrastructure.generated.ReleaseScope.UP_TO)
                .expectedOldRemaining(expectedOldRemaining).executeBeforeUs(executeBeforeUs);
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

    @Override
    public void onReferencePriceAck(long correlationId, int accepted, int refused, int firstRefusedMarketId,
                                    com.openexchange.core.domain.ReferencePriceRefusal firstReason) {
        referencePriceAckEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).accepted(accepted).refused(refused).firstRefusedMarketId(firstRefusedMarketId)
                .firstReason(com.openexchange.core.infrastructure.generated.ReferencePriceRefusal.get((short) firstReason.code()));
        flush(referencePriceAckEncoder.encodedLength(), CH_ACKS, Routing.ORIGIN);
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
                sideCode, price, quantity, budget, timeInForceCode, ReleaseScope.UP_TO, 0L, 0L);
    }

    @Override
    public void onMeDispatchReply(long dispatchSeq, long commandIdHigh, long commandIdLow, DispatchKind kind, long userId,
                                  long omsOrderId, long oldOrderId, int marketId, int orderTypeCode, int sideCode, long price,
                                  long quantity, long budget, int timeInForceCode, ReleaseScope releaseScope,
                                  long expectedOldRemaining, long executeBeforeUs) {
        encodeDispatch(dispatchSeq, commandIdHigh, commandIdLow, kind, userId, omsOrderId, oldOrderId, marketId, orderTypeCode,
                sideCode, price, quantity, budget, timeInForceCode, releaseScope, expectedOldRemaining, executeBeforeUs);
        flush(meDispatchEncoder.encodedLength(), CH_DISPATCH, Routing.ORIGIN);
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
        final AccountLock lock = account == null ? null : account.lock();
        userBalancesEncoder.lockVersion(lock == null ? 0L : lock.version())
                .withdrawalsBlocked(lock != null && lock.withdrawals() ? BoolFlag.TRUE : BoolFlag.FALSE)
                .newOrdersBlocked(lock != null && lock.newOrders() ? BoolFlag.TRUE : BoolFlag.FALSE)
                .lockReason(AccountLockReason.get((short) (lock == null ? AccountLock.REASON_NONE : lock.reason())));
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
        coreConfigReportEncoder.wrapAndApplyHeader(buffer, 0, headerEncoder)
                .correlationId(correlationId).configVersion(r.configVersion()).behaviorVersion(r.behaviorVersion())
                .limitsVersion(r.limitsVersion()).orderRequestTtlMs(r.orderRequestTtlMs()).moneyRequestTtlMs(r.moneyRequestTtlMs())
                .orderEventRingCapacity(r.orderEventRingCapacity()).maxRememberedRequests(r.maxRememberedRequests())
                .maxUsers(r.maxUsers()).maxOpenOrders(r.maxOpenOrders())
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
                    .circuitBreaker(r.haltedBy(i) != HaltedBy.NONE ? BoolFlag.TRUE : BoolFlag.FALSE)
                    .haltedBy(toSbe(r.haltedBy(i)));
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
            case START_CHECK:        return com.openexchange.core.infrastructure.generated.RejectReason.START_CHECK;
            case CORE_BEHIND:        return com.openexchange.core.infrastructure.generated.RejectReason.CORE_BEHIND;
            case EXCHANGE_HELD:      return com.openexchange.core.infrastructure.generated.RejectReason.EXCHANGE_HELD;
            case EXCHANGE_SEALED:    return com.openexchange.core.infrastructure.generated.RejectReason.EXCHANGE_SEALED;
            case TOO_MANY_PENDING_REQUESTS:
                return com.openexchange.core.infrastructure.generated.RejectReason.TOO_MANY_PENDING_REQUESTS;
            case TOO_MANY_USERS:     return com.openexchange.core.infrastructure.generated.RejectReason.TOO_MANY_USERS;
            case LIMITS_MISSING:     return com.openexchange.core.infrastructure.generated.RejectReason.LIMITS_MISSING;
            case ACCOUNT_LOCKED:     return com.openexchange.core.infrastructure.generated.RejectReason.ACCOUNT_LOCKED;
            // Mapped exhaustively above; a new reason without a wire value must fail loudly here, never
            // decode as "accepted" (NONE), which is the silent-wrong-value class of bug.
            default: throw new IllegalArgumentException("unmapped RejectReason " + r);
        }
    }
}
