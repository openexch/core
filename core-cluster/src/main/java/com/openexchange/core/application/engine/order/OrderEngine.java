// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreOrderView;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.HaltedBy;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.ReleaseResult;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.domain.commands.SettleCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.Market;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import org.agrona.collections.Long2ObjectHashMap;

import java.util.Arrays;
import java.util.function.Consumer;
import java.util.function.IntFunction;

/**
 * Order lifecycle admission and risk (lifecycle spec B1-B7, risk spec B1-B7). One apply, one
 * decision: validate, gate, requestId, rate, breaker, size/notional, collar, slot, position, hold, then the
 * record, the indexes, the GTD deadline, the ME dispatch and the egress. A reject mutates nothing but the
 * rate counters (and only from the rate check on). The hold IS the balance check. Everything replicated here
 * is snapshotted (layout sections 2, 3, 4, 6); every index is derived from the records.
 *
 * <p>FOK is taken on a plain LIMIT order only; any other type with it is refused UNSUPPORTED_TIF.</p>
 */
public final class OrderEngine {

    public static final int SIDE_BUY = 0;
    public static final int SIDE_SELL = 1;
    public static final int TYPE_LIMIT = 0;
    public static final int TYPE_MARKET = 1;
    public static final int TYPE_LIMIT_MAKER = 2;
    public static final int TYPE_STOP_LOSS = 3;
    public static final int TYPE_STOP_LIMIT = 4;
    public static final int TYPE_TRAILING_STOP = 5;
    public static final int TYPE_ICEBERG = 6;
    /** The match engine's reject reason TOO_LATE: the command reached it after its executeBeforeUs. */
    static final int ME_TOO_LATE = 19;
    public static final int TIF_GTC = 0;
    public static final int TIF_IOC = 1;
    public static final int TIF_FOK = 2;
    public static final int TIF_GTD = 3;
    public static final int MARKETS = Market.MAX_ID; // before a catalog is recorded
    private static final long ONE_FP = 100_000_000L;
    private static final int T_CREATE = 50;
    private static final int T_CANCEL = 51;
    private static final int T_ADMIN_CANCEL = 90;
    private static final int T_RISK = 71;
    private static final int T_BREAKER = 72;
    private static final int T_AMEND = 52;
    private static final int T_ORDER_SNAPSHOT = 53;
    private static final int T_QUARANTINE = 74;
    private static final int T_PENDING_DISPATCH = 65;
    private static final int T_ORDER_EVENTS = 54;
    /** RequestOrderEvents page cap: a larger maxEvents is clamped, so one reply stays far below a session's egress ceiling. */
    public static final int ORDER_EVENTS_CAP = 4096;
    /** Replace window observability deadline (lifecycle B5, D6): no state change when it fires. */
    public static final long REPLACE_DEADLINE_MS = 10_000L;
    /** RequestOrderSnapshot page cap (contract 3.6). */
    public static final int ORDER_SNAPSHOT_PAGE = 512;
    public static final int PENDING_DISPATCH_DEFAULT = 1024;
    public static final int PENDING_DISPATCH_CAP = 4096;
    private static final int ST_NEW = 0;
    private static final int ST_PARTIALLY_FILLED = 1;
    private static final int ST_FILLED = 2;
    private static final int ST_CANCELLED = 3;
    private static final int ST_REJECTED = 4;
    private static final int ST_EXPIRED = 5;
    private static final int ST_PENDING_NEW = 6;
    private static final int ST_PENDING_REPLACE = 9;
    private static final int RESULT_APPLIED = 0;
    private static final int RESULT_REJECTED = 1;
    private static final int RESULT_CONFLICT = 2;
    private static final int RESULT_CAPACITY = 3;
    private static final int RESULT_UNKNOWN_LEG = 4;
    private static final int RESULT_NOT_OWNER = 5;
    private static final int RESULT_UNKNOWN_MARKET = 6;
    private static final int RESULT_RELEASED = 7;
    private static final int RESULT_INVALID = 8;
    private static final int RESULT_LEG_LIVE_RELEASE = 2; // ReleaseResult.LEG_LIVE
    /** The deferred UP_TO list (capacity 8); a fifth entry in one apply is a bug (IllegalStateException). */
    private static final int DEFERRED_CAPACITY = 8;
    private static final int DEFERRED_LIMIT = 4;
    /** {@link CoreEventSink#onReleaseEffect} row codes: C1..C6, E1..E4, abandonment. */
    public static final int ROW_C1 = 1, ROW_C2 = 2, ROW_C3 = 3, ROW_C4 = 4, ROW_C5 = 5, ROW_C6 = 6;
    public static final int ROW_E1 = 11, ROW_E2 = 12, ROW_E3 = 13, ROW_E4 = 14, ROW_ABANDON = 21;

    private static final int ST_PENDING_TRIGGER = 7;

    /**
     * The SettleRejected reason of a trade core cannot bind to its own orders (rows B1-B10 of {@link #bind}), detail =
     * {@code row * 10 + side} (side 1 taker, 2 maker, 0 trade-level). The wire has no dedicated value yet; INVALID_PARTY is
     * the existing one whose meaning covers it (a party of the trade is not a valid party to it), and its detail never
     * collides: the field checks put the party id there, which is then {@code <= 0}, while a binding detail is 11..100.
     * When the schema gains its own value this one line switches.
     */
    public static final SettleRejectReason TRADE_NOT_BOUND = SettleRejectReason.INVALID_PARTY;
    /** The leg cases of a bound trade side (B6): the current leg, the implicit ack of a pending CREATE, a replace's new leg. */
    private static final int LEG_CURRENT = 1, LEG_IMPLICIT_ACK = 2, LEG_NEW_IN_WINDOW = 3;

    private final SettleCommand settleCommand = new SettleCommand();
    /** The result of the last {@link #bind}: the two orders and their leg cases (valid only inside the trade apply). */
    private CoreOrder boundTaker;
    private CoreOrder boundMaker;
    private int boundTakerCase;
    private int boundMakerCase;
    /** Node-local: trades refused for binding row B{@code i} (index 1..10; index 0 unused). */
    private final long[] tradeUnboundCount = new long[11];
    private final TriggerBook triggers = new TriggerBook();
    private final org.agrona.collections.LongArrayList firedScratch = new org.agrona.collections.LongArrayList();
    private final org.agrona.collections.LongArrayList trailingScratch = new org.agrona.collections.LongArrayList();
    /** The orders of one tick to fire, or to end, in the order of their ids. */
    private long[] idScratch = new long[64];
    /**
     * Derived ({@link #rebuildDerived}): the icebergs whose slice was used up while their market was not working, by orderId.
     * A quarantined one is not here: it never gets a next slice.
     */
    private final java.util.TreeSet<Long> waitingIcebergs = new java.util.TreeSet<>();
    /** Derived: the market may have an order whose end waits ({@link #isHeld}), so its next tick or sweep looks for them. */
    private final boolean[] held = new boolean[CoreConfigStateMachine.MAX_MARKETS + 1];
    private final org.agrona.collections.LongArrayList heldScratch = new org.agrona.collections.LongArrayList();
    /** Derived: {@link #notHalted} of each market at the last {@link #workingChanged}; only a transition is read from it. */
    private final boolean[] working = new boolean[CoreConfigStateMachine.MAX_MARKETS + 1];
    /**
     * Node-local copies for the metrics page, by marketId, written by the service thread where the value changes
     * ({@link #publishMarketState}): breaker 0 or 1, the market gate's reason bits, stops waiting 0 or 1.
     */
    private final int[] breakerGauge = new int[CoreConfigStateMachine.MAX_MARKETS + 1];
    private final int[] gateReasonsGauge = new int[CoreConfigStateMachine.MAX_MARKETS + 1];
    private final int[] stopsWaitGauge = new int[CoreConfigStateMachine.MAX_MARKETS + 1];
    /** Node-local: markets that went from not working back to working. */
    private long reopenedCount;
    private long invalidTickCount;
    private long triggeredCount;
    private long sliceCount;
    private final CoreOrderView[] snapshotPage = new CoreOrderView[ORDER_SNAPSHOT_PAGE + 1]; // one more says whether more follow

    private final CoreEngine ledger;
    private final OrderStore orders = new OrderStore();
    private final RequestTable requests = new RequestTable();
    /** The newest order events for RequestOrderEvents (replicated, snapshotted). Capacity follows the limits record. */
    /** The ME cause of the events emitted by the apply in progress; zeros outside an ME apply. */
    private final MeCause meCause = new MeCause();
    private final OrderEventRing eventRing = new OrderEventRing(
            com.openexchange.core.application.engine.config.CoreLimits.DEFAULT_ORDER_EVENT_RING_CAPACITY);
    private final MarketRisk[] markets = new MarketRisk[CoreConfigStateMachine.MAX_MARKETS + 1];
    /** Shared by every user: the catalog's width now. */
    private final java.util.function.IntSupplier catalogSlots = this::catalogSlots;
    private final Long2ObjectHashMap<UserRisk> users = new Long2ObjectHashMap<>();
    private long[] userScratch = new long[256];

    // Diagnostics (node-local, not replicated, not snapshotted).
    private long staleTerminalCount;
    private long staleOutcomeCount;
    private long redundantOutcomeCount;
    private long implicitAckCount;
    private long conflictCount;
    private long cancelRefusedCount;
    private long replaceSlowCount;
    private long tradeGapCount;
    private long orderFaultCount;
    private long acceptedCount;
    private long rejectedCount;
    private long cancelledCount;
    private long staleTicks;
    /** Ticks applied past the version check (node-local, not snapshotted, like {@link #staleTicks}). */
    private long tickAppliedCount;
    // (node-local)
    private long legRegressionCount;
    private long oldCancelledIgnoredCount;
    /**
     * The ME reason code of the feed entry being applied (255 = none). Set by the 63/64 entry, consumed once
     * by {@link #terminalize} or {@link #abortReplace} in that apply, reset in a finally. Transient, never replicated.
     */
    private int pendingMeReason = NOT_ME_SOURCED;
    private static final int NOT_ME_SOURCED = 255;

    // ---- the ME link (replicated, section 11), the derived index and the deferred release list ----
    /** The release backlog (section 11). */
    private final ReleaseBacklog backlog = new ReleaseBacklog();
    /** The pending-dispatch index (derived; rebuilt by {@link #rebuildDerived}). Behaviour-independent. */
    private final PendingDispatchIndex index = new PendingDispatchIndex();
    /** The last applied {@code ledgerSize}, clamped to {@code [0, meLedgerCapacity]} at apply (section 11). */
    private long meLedgerSize;
    /** The Schmitt-trigger state of the capacity gate (section 11). */
    private boolean capacityHigh;
    /** UP_TO releases recorded in this apply, flushed by {@link #endApply}. Transient. */
    private final long[] deferredOrder = new long[DEFERRED_CAPACITY];
    private final long[] deferredFloor = new long[DEFERRED_CAPACITY];
    private int deferredCount;
    private final MeOutcomeView defaultOutcome = new MeOutcomeView();
    /**
     * Review Q1 option (d), transient: the 64 being applied is the one that set or kept F_ME_RELEASED on a pending CREATE
     * (Table A rows 7 and 8); only a terminal reached from it skips M11. Reset after every 64.
     */
    private boolean skipOrderRelease;
    /**
     * Node-local: orphan cancels whose last outcome was CAPACITY (E4); counted in {@link #capacityParked} so
     * MeCapacityParked fires instead of DispatchStuck. Not snapshotted: after a restore it is empty until the orphan's next
     * outcome (the forwarder's resync re-offers it either way).
     */
    private final org.agrona.collections.LongHashSet orphanCapacityWait = new org.agrona.collections.LongHashSet();

    // Node-local counters
    private long releaseMintedUpToCount;
    private long releaseMintedOrderCount;
    /**
     * Release mints that replaced an entry still at stage RELEASE: its seq left the index unconfirmed and is never
     * re-offered. Counted in the apply path like the minted counters, so equal on every member that applied the same
     * log; node-local and not snapshotted like them.
     */
    private long releaseSupersededCount;
    private long releaseConfirmedCount;
    private long releaseConfirmStaleCount;
    private long releaseAbandonedCount;
    private long releaseSkippedCount;
    private long legLiveCount;
    private long legLiveDuplicateCount;
    private long orphanCancelCount;
    private long parkedCount;
    private long releasedLateCount;
    private long meInvalidCount;
    private long meReleaseEarlyCount;
    private long meAmendMismatchCount;
    private long capacityWhileOpenCount;
    private long capacityOutcomeCount;
    private long meLinkMismatchCount;
    private long meLedgerSizeClampedCount;
    private long lateApplyOnDeadOrderCount;
    private long legZeroRefusedCount;
    private long terminalWithPendingCreateCount;
    private long restoreCapacityBitWithoutHighCount;
    private long pendingReplyVisited;
    // Maintained gauges (plain longs written on the service thread at each transition)
    private long capacityParked;
    private long quarantinedLive;
    /** Node-local: quarantine exits by {@link ExitResult}. */
    private final long[] quarantineExits = new long[ExitResult.values().length];
    private long pendingOldestSeq;
    /** Live pending creates and amends (derived). */
    private long pendingEntries;
    private long oldestReleaseSeq;

    public OrderEngine(final CoreEngine ledger) {
        this.ledger = ledger;
        for (int m = 0; m < markets.length; m++) {
            markets[m] = new MarketRisk(m);
        }
    }

    // ---------------------------------------------------------------- cluster time

    /** The bound unit of cluster time (null before {@link CoreEngine#bindClusterTime}); service thread only. */
    private ClusterTime time;
    /** {@link #REPLACE_DEADLINE_MS}, one second and one minute in cluster units, converted once at the bind. */
    private long replaceWindow;
    private long oneSecond;
    private long oneMinute;

    /** Called once by {@link CoreEngine#bindClusterTime}: every duration this engine adds to log time, converted. */
    public void bindClusterTime(final ClusterTime bound) {
        matchClock.bindClusterTime(bound);
        this.replaceWindow = bound.millis(REPLACE_DEADLINE_MS);
        this.oneSecond = bound.seconds(1);
        this.oneMinute = bound.minutes(1);
        this.time = bound;
    }

    /** The bound cluster time; an entry before the bind is refused by name (the applier halts before this). */
    private ClusterTime time() {
        final ClusterTime t = time;
        if (t == null) {
            throw new IllegalStateException("[CLUSTER-TIME] an order entry before the cluster time unit was bound");
        }
        return t;
    }

    // ---------------------------------------------------------------- CreateOrder

    public void applyCreate(final CreateOrderCommand c, final long timestamp) {
        if (ledger.refuseUnconfigured()) {
            return;
        }
        createBody(c, timestamp);
        endApply();
    }

    private void createBody(final CreateOrderCommand c, final long timestamp) {
        ledger.observeLogTime(timestamp);
        final long now = ledger.getLastLogTime();
        final CoreEventSink sink = ledger.eventSink();

        // Behaviour 4: a retried create always gets its stored decision. With a requestId and a real user the lookup
        // runs first, before the market, shape, time-in-force, flags, expiry, gate and tick/lot/band checks: a hit answers
        // with the stored decision (mismatch, stored reject, or the duplicate ack) and a miss falls through to the checks
        // below in their order. A create that reaches the checks without a requestId or a real user is refused by them
        // (INVALID, MISSING_REQUEST_ID) before anything is recorded, so this is the only lookup.
        if (c.userId > 0 && (c.requestIdHigh != 0 || c.requestIdLow != 0) && replayStoredCreate(sink, c, now)) {
            return;
        }

        final CoreRejectReason heldBack = ledger.orderRefusal();
        if (heldBack != null) {
            reject(sink, c, heldBack, 0L, now, false);
            return;
        }

        // 0. structure + gate: input errors and operations create no user state and consume no budget
        final var market = ledger.coreConfig().market(c.marketId);
        if (market == null) {
            reject(sink, c, CoreRejectReason.UNKNOWN_MARKET, c.marketId, now, false);
            return;
        }
        if (c.quantity <= 0 || c.price < 0 || c.budget < 0 || c.stopPrice < 0 || c.trailingDelta < 0 || c.displayQty < 0
                || c.expiresAtUs < 0 || (c.side != SIDE_BUY && c.side != SIDE_SELL) || c.orderType < 0 || c.orderType > 6
                || c.timeInForce < 0 || c.timeInForce > 3 || c.userId <= 0) {
            reject(sink, c, CoreRejectReason.INVALID, c.quantity <= 0 ? c.quantity : c.side, now, false);
            return;
        }
        // field shape per type: price-less types carry no price, only they may carry a budget
        final boolean priceLess = isPriceLess(c.orderType);
        if (priceLess ? c.price != 0 : c.price <= 0) {
            reject(sink, c, CoreRejectReason.INVALID, c.price, now, false);
            return;
        }
        if (!priceLess && c.budget != 0) {
            reject(sink, c, CoreRejectReason.INVALID, c.budget, now, false);
            return;
        }
        if (!syntheticFieldsValid(c)) {
            reject(sink, c, CoreRejectReason.INVALID, c.orderType, now, false);
            return;
        }
        if (unsupportedTif(c.orderType, c.timeInForce)) {
            reject(sink, c, CoreRejectReason.UNSUPPORTED_TIF, c.timeInForce, now, false);
            return;
        }
        if (c.flags != 0) {
            reject(sink, c, CoreRejectReason.UNSUPPORTED_FLAGS, c.flags, now, false);
            return;
        }
        // a client's GTD instant is epoch microseconds of cluster time, the unit it is compared and indexed in: it is
        // stored, indexed, published and named in an EXPIRED reject exactly as the client sent it, never converted
        if (c.timeInForce == TIF_GTD) {
            if (c.expiresAtUs <= now) {
                reject(sink, c, CoreRejectReason.EXPIRED, c.expiresAtUs, now, false);
                return;
            }
        } else if (c.expiresAtUs != 0) {
            reject(sink, c, CoreRejectReason.INVALID, c.expiresAtUs, now, false);
            return;
        }
        if (c.requestIdHigh == 0 && c.requestIdLow == 0) {
            reject(sink, c, CoreRejectReason.MISSING_REQUEST_ID, 0, now, false);
            return;
        }
        if (!ledger.gate().admits(c.marketId)) {
            reject(sink, c, entryRefusal(c.marketId), c.marketId, now, false);
            return;
        }
        // 0a. tick, lot and price band from the recorded CoreConfig; structural
        final CoreRejectReason shape = behaviourShape(c.marketId, c.price, c.stopPrice, c.quantity);
        if (shape != null) {
            reject(sink, c, shape, c.price, now, false);
            return;
        }

        // The displayed quantity is sent as a child order. Both it and the remaining hidden quantity
        // must be whole lots, or a valid parent can generate off-lot fills with a rounded-down notional.
        if (c.orderType == TYPE_ICEBERG && market.lotSize() > 0 && c.displayQty % market.lotSize() != 0) {
            reject(sink, c, CoreRejectReason.QTY_OFF_LOT, c.displayQty, now, false);
            return;
        }

        // 0b. clientOrderId: unique among the user's ACTIVE orders; reusable once the order is gone
        if ((c.clientOrderIdHigh != 0 || c.clientOrderIdLow != 0)
                && orders.activeByClientId(c.userId, c.clientOrderIdHigh, c.clientOrderIdLow) != 0) {
            reject(sink, c, CoreRejectReason.DUPLICATE_CLIENT_ORDER_ID,
                    orders.activeByClientId(c.userId, c.clientOrderIdHigh, c.clientOrderIdLow), now, false);
            return;
        }

        // 0c. room to remember the decision; before the rate window, so a create refused here changes nothing
        if (noRoomFor(false)) {
            reject(sink, c, CoreRejectReason.TOO_MANY_PENDING_REQUESTS, ledger.limits().maxRememberedRequests(), now, false);
            return;
        }

        // 0d. a user without an account has nothing to hold. Refused before the first row for it is made: only a deposit makes a
        // user, and maxUsers bounds those. Not remembered, because the rate window below does not count it
        final Account account = ledger.account(c.userId);
        if (account == null) {
            reject(sink, c, CoreRejectReason.INSUFFICIENT_FUNDS, 0, now, false);
            return;
        }
        if (account.newOrdersBlocked()) { // not remembered either: the same request works once the lock is gone
            reject(sink, c, CoreRejectReason.ACCOUNT_LOCKED, 0, now, false);
            return;
        }
        // 0e. room for the order itself; before the rate window as well, so the same request works once there is room
        if (openOrderPlaces() >= ledger.limits().maxOpenOrders()) {
            reject(sink, c, CoreRejectReason.TOO_MANY_OPEN_ORDERS, ledger.limits().maxOpenOrders(), now, false);
            return;
        }

        final MarketRisk m = markets[c.marketId];
        final UserRisk u = userOrCreate(c.userId);
        u.ensureMarket(c.marketId); // the market may be newer than the user: make room before anything changes

        // 1. rate: fixed windows on log time; the one deliberate mutation on a reject. The refusal is not remembered, so a
        // flood stores nothing and the same requestId may be sent again: this check bounds the request table
        // (RequestTable), so everything remembered below has passed it
        u.roll(time(), oneSecond, oneMinute, now);
        if (u.secCount >= m.maxOrdersPerSec || u.minCount >= m.maxOrdersPerMin) {
            reject(sink, c, CoreRejectReason.RATE_LIMIT, u.secCount >= m.maxOrdersPerSec ? m.maxOrdersPerSec : m.maxOrdersPerMin, now, false);
            return;
        }
        u.secCount++;
        u.minCount++;

        // 2. breaker
        if (m.breakerTripped()) {
            reject(sink, c, CoreRejectReason.CIRCUIT_BREAKER, c.marketId, now, true);
            return;
        }

        // 3. size + notional (one reference price for the notional AND the hold)
        if (c.quantity < m.minQuantity) {
            reject(sink, c, CoreRejectReason.SIZE_TOO_SMALL, m.minQuantity, now, true);
            return;
        }
        if (c.quantity > m.maxQuantity) {
            reject(sink, c, CoreRejectReason.SIZE_TOO_LARGE, m.maxQuantity, now, true);
            return;
        }
        long refPrice = c.price;
        long budget = c.budget;
        final boolean priceLessBuy = priceLess && c.side == SIDE_BUY;
        if (c.orderType == TYPE_MARKET && (c.side == SIDE_BUY ? m.bestAsk : m.bestBid) <= 0) {
            // its worst price comes from this quote, so a budget does not replace it
            reject(sink, c, CoreRejectReason.NO_REFERENCE_PRICE, c.marketId, now, true);
            return;
        }
        if (priceLess && c.side == SIDE_SELL) {
            // valued for the notional limits only, without the slippage: the hold of a sell is its quantity
            refPrice = c.orderType == TYPE_STOP_LOSS ? c.stopPrice : m.bestBid;
            if (refPrice <= 0) {
                reject(sink, c, CoreRejectReason.NO_REFERENCE_PRICE, c.marketId, now, true);
                return;
            }
        }
        if (priceLessBuy && budget == 0) {
            // the deterministic estimate: MARKET on the ask, STOP_LOSS on its stop price,
            // TRAILING_STOP on ask + delta (its trigger point if the ask never falls), times (1 + slippage bps)
            final long base;
            if (c.orderType == TYPE_STOP_LOSS) {
                base = c.stopPrice;
            } else {
                if (m.bestAsk <= 0) {
                    reject(sink, c, CoreRejectReason.NO_REFERENCE_PRICE, c.marketId, now, true);
                    return;
                }
                if (c.orderType == TYPE_TRAILING_STOP && m.bestAsk > Long.MAX_VALUE - c.trailingDelta) {
                    reject(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, m.bestAsk, now, true);
                    return;
                }
                base = c.orderType == TYPE_TRAILING_STOP ? m.bestAsk + c.trailingDelta : m.bestAsk;
            }
            final long slip = ONE_FP + (long) m.marketBuySlippageBps * 10_000L;
            if (!FixedPoint.multiplyFits(base, slip)) {
                reject(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, base, now, true);
                return;
            }
            refPrice = FixedPoint.multiply(base, slip);
            if (!FixedPoint.multiplyFits(refPrice, c.quantity)) {
                reject(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, refPrice, now, true);
                return;
            }
            budget = FixedPoint.multiply(refPrice, c.quantity);
        }
        long notional = 0L;
        if (priceLessBuy) {
            notional = budget;
        } else if (refPrice > 0) {
            if (!FixedPoint.multiplyFits(refPrice, c.quantity)) {
                reject(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, refPrice, now, true);
                return;
            }
            notional = FixedPoint.multiply(refPrice, c.quantity);
        }
        // a BUY whose notional rounds to zero in 8dp has nothing to lock: refused here, never at the hold
        if ((c.side == SIDE_BUY && notional <= 0) || notional < m.minNotional) {
            reject(sink, c, CoreRejectReason.NOTIONAL_TOO_SMALL, notional, now, true);
            return;
        }
        if (notional > m.maxNotional) {
            reject(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, notional, now, true);
            return;
        }

        // 4. collar against the last applied trade, exact basis points
        if (c.price > 0 && m.lastTradePrice > 0 && m.priceCollarBps > 0) {
            final long dev = Math.abs(c.price - m.lastTradePrice);
            final long limit = bps(m.lastTradePrice, m.priceCollarBps);
            if (dev > limit) {
                reject(sink, c, CoreRejectReason.PRICE_COLLAR, limit, now, true);
                return;
            }
        }

        // 4b. a stop that is already crossed would fire on the next tick: refused
        if (c.orderType == TYPE_STOP_LOSS || c.orderType == TYPE_STOP_LIMIT) {
            final boolean crossed = c.side == SIDE_SELL ? m.bestBid > 0 && m.bestBid <= c.stopPrice
                    : m.bestAsk > 0 && m.bestAsk >= c.stopPrice;
            if (crossed) {
                reject(sink, c, CoreRejectReason.STOP_WOULD_TRIGGER_IMMEDIATELY, c.side == SIDE_SELL ? m.bestBid : m.bestAsk, now, true);
                return;
            }
        }

        // 5. slot = membership in the open set
        if (orders.openCount(c.userId) >= m.maxOpenOrders) {
            reject(sink, c, CoreRejectReason.OPEN_ORDER_LIMIT, m.maxOpenOrders, now, true);
            return;
        }

        // 7. Opposite orders may never fill. Include every live order on this side.
        final long projected = u.projected(c.marketId, c.side, c.quantity);
        if (projected == Long.MIN_VALUE) {
            reject(sink, c, CoreRejectReason.INVALID, u.position(c.marketId), now, true);
            return;
        }
        if (Math.abs(projected) > m.maxPositionPerMarket) {
            reject(sink, c, CoreRejectReason.POSITION_LIMIT, projected, now, true);
            return;
        }

        // 8. the hold: BUY locks quote notional/budget, SELL locks base quantity
        final int holdAsset = c.side == SIDE_BUY ? market.quoteAssetId() : market.baseAssetId();
        final long holdAmount = c.side == SIDE_BUY ? notional : c.quantity;
        final long orderId = ledger.getNextOrderId() <= 0 ? 1L : ledger.getNextOrderId();
        final RejectReason held = account.hold(orderId, holdAsset, holdAmount);
        if (!held.accepted()) {
            reject(sink, c, held == RejectReason.INSUFFICIENT_FUNDS ? CoreRejectReason.INSUFFICIENT_FUNDS
                    : CoreRejectReason.NOTIONAL_TOO_SMALL, holdAmount, now, true);
            return;
        }

        // ---- accepted: record, indexes, deadline, dispatch, egress (nothing above this line mutated
        //      anything but the rate counters and the hold)
        ledger.setNextOrderId(orderId + 1);
        final CoreOrder o = orders.acquire();
        o.orderId = orderId;
        o.userId = c.userId;
        o.clientOrderIdHigh = c.clientOrderIdHigh;
        o.clientOrderIdLow = c.clientOrderIdLow;
        o.requestIdHigh = c.requestIdHigh;
        o.requestIdLow = c.requestIdLow;
        o.marketId = c.marketId;
        o.side = (byte) c.side;
        o.orderType = (byte) c.orderType;
        o.timeInForce = (byte) c.timeInForce;
        o.flags = c.flags;
        o.price = c.price;
        o.quantity = c.quantity;
        o.budget = budget;
        o.stopPrice = c.stopPrice;
        o.trailingDelta = c.trailingDelta;
        o.displayQty = c.displayQty;
        o.expiresAtUs = c.timeInForce == TIF_GTD ? c.expiresAtUs : 0L;
        final boolean armed = isTriggered(c.orderType);
        o.status = (byte) (armed ? OrderStatus.PENDING_TRIGGER.code() : OrderStatus.PENDING_NEW.code());
        o.remainingQty = c.quantity;
        o.holdAssetId = holdAsset;
        o.holdAmount = holdAmount;
        o.createdAtUs = now;
        o.updatedAtUs = now;
        o.attempt = 0;
        if (c.orderType == TYPE_MARKET) {
            o.protectionPrice = protectionPrice(m, c.side);
        }
        if (c.orderType == TYPE_TRAILING_STOP) {
            final long quote = c.side == SIDE_SELL ? m.bestBid : m.bestAsk;
            o.trailingArmPrice = quote > 0 ? quote : 0L;
        }
        if (c.orderType == TYPE_ICEBERG) {
            o.sliceRemainingQty = c.displayQty;
            o.hiddenQty = c.quantity - c.displayQty;
        }
        if (!armed) {
            o.pendingKind = (byte) CoreOrder.PK_CREATE;
            o.lastKind = (byte) CoreOrder.PK_CREATE;
            o.set(CoreOrder.F_DISPATCH_PENDING);
        }
        if (c.timeInForce == TIF_IOC) {
            o.set(CoreOrder.F_IOC);
        }
        if (c.timeInForce == TIF_FOK) {
            o.set(CoreOrder.F_FOK); // Native FOK, a plain LIMIT create only (admission above)
        }
        final long eventSeq = ledger.getEventSeq() + 1;
        ledger.setEventSeq(eventSeq);
        o.eventSeq = eventSeq;
        orders.add(o);
        u.reserve(o.marketId, o.side, o.remainingQty);
        if (armed) {
            triggers.add(o);
        }
        if (o.expiresAtUs > 0) {
            ledger.deadlines().add(o.expiresAtUs, orderId, DeadlineIndex.KIND_GTD);
        }
        remember(c.userId, c.requestIdHigh, c.requestIdLow, c.fingerprint(), now, RequestTable.KIND_CREATE, orderId, 0);
        acceptedCount++;

        sink.onBalanceUpdate(c.userId, holdAsset, account.available(holdAsset), account.locked(holdAsset));
        if (!armed) {
            dispatch(sink, o);
        }
        sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, orderId, c.userId, c.marketId,
                armed ? OrderStatus.PENDING_TRIGGER : OrderStatus.PENDING_NEW, false, holdAsset, holdAmount, now, eventSeq,
                o.filledQty, o.remainingQty, o.cumQuoteQty);
        publishEvent(eventSeq, o, EventKind.ACCEPTED, CoreRejectReason.NONE, 0L, 0L, 0L, account.holdRemaining(orderId), now,
                NOT_ME_SOURCED);
    }

    /**
     * The requestId lookup of the create path. False on a miss. On a hit the stored decision is the answer and nothing
     * is consumed: a different payload is REQUEST_ID_PAYLOAD_MISMATCH, a stored reject replays, a stored acceptance is
     * acked as a duplicate with the live order's status (PENDING_NEW with no hold once the order is gone).
     */
    private boolean replayStoredCreate(final CoreEventSink sink, final CreateOrderCommand c, final long now) {
        final RequestTable.Entry seen = decided(c.userId, c.requestIdHigh, c.requestIdLow);
        if (seen == null) {
            return false;
        }
        if (!seen.matches(RequestTable.KIND_CREATE, c.fingerprint())) {
            reject(sink, c, CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, seen.requestSeq, now, false);
            return true;
        }
        if (seen.reason != 0) {
            reject(sink, c, reasonOf(seen.reason), 0, now, false); // the stored decision stands
            return true;
        }
        final CoreOrder live = orders.get(seen.orderId);
        sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, seen.orderId, c.userId, c.marketId,
                live == null ? OrderStatus.PENDING_NEW : statusOf(live), true,
                live == null ? 0 : live.holdAssetId, live == null ? 0L : live.holdAmount, now, live == null ? 0L : live.eventSeq,
                filledOf(live), remainingOf(live), cumQuoteOf(live));
        return true;
    }

    /**
     * Admission table: IOC native on LIMIT and MARKET, FOK native on LIMIT only, every other IOC/FOK cell
     * UNSUPPORTED_TIF (stops, trailing and iceberg keep GTC/GTD only).
     */
    private static boolean unsupportedTif(final int orderType, final int tif) {
        if (tif == TIF_FOK) {
            return orderType != TYPE_LIMIT;
        }
        if (tif == TIF_IOC) {
            return orderType != TYPE_LIMIT && orderType != TYPE_MARKET;
        }
        return false;
    }

    // ---------------------------------------------------------------- admission shape

    /**
     * A priced order must sit on the tick and inside [minPrice, maxPrice] of the recorded CoreConfig, a stop price on
     * the tick, a quantity on the lot (lotSize > 0).
     */
    private CoreRejectReason behaviourShape(final int marketId, final long price, final long stopPrice, final long quantity) {
        final com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef d = ledger.coreConfig().market(marketId);
        if (d == null) {
            return CoreRejectReason.UNKNOWN_MARKET;
        }
        if (price > 0) {
            if (price < d.minPrice() || price > d.maxPrice()) {
                return CoreRejectReason.PRICE_OUT_OF_BAND;
            }
            if (price % d.tickSize() != 0) {
                return CoreRejectReason.PRICE_OFF_TICK;
            }
        }
        if (stopPrice > 0 && stopPrice % d.tickSize() != 0) {
            return CoreRejectReason.PRICE_OFF_TICK;
        }
        if (d.lotSize() > 0 && quantity % d.lotSize() != 0) {
            return CoreRejectReason.QTY_OFF_LOT;
        }
        return null;
    }

    // ---------------------------------------------------------------- synthetic shape helpers

    /** MARKET, STOP_LOSS and TRAILING_STOP carry no limit price (the ME child is a MARKET order). */
    static boolean isPriceLess(final int orderType) {
        return orderType == TYPE_MARKET || orderType == TYPE_STOP_LOSS || orderType == TYPE_TRAILING_STOP;
    }

    /** A stop or trailing order waits in a trigger book; an iceberg works slices at once. */
    static boolean isTriggered(final int orderType) {
        return orderType == TYPE_STOP_LOSS || orderType == TYPE_STOP_LIMIT || orderType == TYPE_TRAILING_STOP;
    }

    /** Required and forbidden fields per type (the price/budget rules are checked apart). */
    private static boolean syntheticFieldsValid(final CreateOrderCommand c) {
        switch (c.orderType) {
            case TYPE_STOP_LOSS:
                return c.stopPrice > 0 && c.trailingDelta == 0 && c.displayQty == 0;
            case TYPE_STOP_LIMIT:
                return c.stopPrice > 0 && c.trailingDelta == 0 && c.displayQty == 0;
            case TYPE_TRAILING_STOP:
                return c.trailingDelta > 0 && c.stopPrice == 0 && c.displayQty == 0;
            case TYPE_ICEBERG:
                return c.displayQty > 0 && c.displayQty < c.quantity && c.stopPrice == 0 && c.trailingDelta == 0;
            default:
                return c.stopPrice == 0 && c.trailingDelta == 0 && c.displayQty == 0;
        }
    }

    /** The order type the ME sees for the current command of {@code o} (children of stops are MARKET or LIMIT). */
    static int meOrderType(final CoreOrder o) {
        switch (o.orderType) {
            case TYPE_STOP_LOSS:
            case TYPE_TRAILING_STOP:
                return TYPE_MARKET;
            case TYPE_STOP_LIMIT:
            case TYPE_ICEBERG:
                return TYPE_LIMIT;
            default:
                return o.orderType;
        }
    }

    /** The quantity of the current CREATE: an iceberg slice works {@code sliceRemainingQty}, every other create the rest. */
    static long createQuantity(final CoreOrder o) {
        return o.orderType == TYPE_ICEBERG ? o.sliceRemainingQty : o.remainingQty;
    }

    /** The price of the current CREATE: a MARKET create carries its worst price, every other create the limit. */
    static long createPrice(final CoreOrder o) {
        return meOrderType(o) == TYPE_MARKET ? o.protectionPrice : o.price;
    }

    /**
     * The worst price of a MARKET create minted now: the stored quote on the side it takes, moved against the order by
     * {@code marketBuySlippageBps} and rounded back to the tick, inside the market's price range and never 0. The caller
     * has that quote.
     */
    private long protectionPrice(final MarketRisk m, final int side) {
        final MarketDef d = ledger.coreConfig().market(m.marketId);
        return side == SIDE_BUY ? protectionBuy(m.bestAsk, m.marketBuySlippageBps, d.tickSize(), d.maxPrice())
                : protectionSell(m.bestBid, m.marketBuySlippageBps, d.tickSize(), d.minPrice(), d.maxPrice());
    }

    /** {@code ask * (1 + bps)} down to the tick, at most {@code maxPrice} (an overflow included). */
    static long protectionBuy(final long ask, final int bps, final long tick, final long maxPrice) {
        final long width = bps(ask, bps);
        if (width > Long.MAX_VALUE - ask) {
            return maxPrice;
        }
        final long raw = ask + width;
        return Math.min(maxPrice, Math.max(1L, raw - raw % tick));
    }

    /** {@code bid * (1 - bps)} up to the tick, at least {@code minPrice} and one tick. */
    static long protectionSell(final long bid, final int bps, final long tick, final long minPrice, final long maxPrice) {
        final long exact = bid - bps(bid, bps);
        final long over = exact % tick;
        final long up = over == 0 ? exact : exact > Long.MAX_VALUE - (tick - over) ? maxPrice : exact + (tick - over);
        return Math.max(up, Math.max(minPrice, tick));
    }

    /** The dispatch rule of each behaviour; a test stands in the rule of a later one. */
    private IntFunction<DispatchRule> rules = DispatchRule::of;

    /** Test seam: a build that carries another set of dispatch rules. */
    void useDispatchRules(final IntFunction<DispatchRule> other) {
        this.rules = other;
    }

    /** The behaviour a command minted now belongs to. */
    private int mintBehaviour() {
        return (int) ledger.recordedBehaviorVersion();
    }

    /**
     * Mint the ME command the record of {@code o} describes (its pending kind, legs, prices and quantities are set):
     * idHigh = orderId, idLow = attempt << 2 | kind.
     */
    private void dispatch(final CoreEventSink sink, final CoreOrder o) {
        if (o.pendingDispatchSeq != 0) {
            index.remove(o.pendingDispatchSeq); // defensive: one pending command per order (never reached by the live paths)
        }
        final long dispatchSeq = ledger.getDispatchSeq() + 1;
        ledger.setDispatchSeq(dispatchSeq);
        o.pendingDispatchSeq = dispatchSeq;
        o.mintBehaviour = mintBehaviour();
        o.set(CoreOrder.F_DISPATCH_PENDING);
        index.add(dispatchSeq, o.orderId, PendingDispatchIndex.TAG_TRADING);
        if (o.pendingKind != CoreOrder.PK_CANCEL) {
            pendingEntries++;
        }
        if (rules.apply(o.mintBehaviour).trading(sink, false, o, time())) {
            immediateWithoutLimitCount++;
        }
    }

    /** The wire timeInForce of a create: GTC 0, IOC 1, FOK 2 (GTD 0); every other kind carries 0. */
    static int createTimeInForce(final CoreOrder o) {
        return o.timeInForce == TIF_IOC ? TIF_IOC : o.timeInForce == TIF_FOK ? TIF_FOK : TIF_GTC;
    }

    /** The next command of the order: its attempt number and its kind, which stay after the match engine answered. */
    private static void nextCommand(final CoreOrder o, final int kind) {
        o.attempt++;
        o.pendingKind = (byte) kind;
        o.lastKind = (byte) kind;
    }

    /** Mint the single cancel for a resting leg (attempt+1, kind CANCEL) and say so on the orders channel. */
    private void mintCancel(final CoreOrder o, final long now) {
        nextCommand(o, CoreOrder.PK_CANCEL);
        o.unset(CoreOrder.F_EXIT_WAITING); // a waiting quarantine exit has its cancel now
        o.updatedAtUs = now;
        dispatch(ledger.eventSink(), o);
        emitEvent(o, EventKind.DISPATCHED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
    }

    private void clearPending(final CoreOrder o) {
        if (o.pendingDispatchSeq != 0) {
            index.remove(o.pendingDispatchSeq);
        }
        if (o.has(CoreOrder.F_ME_CAPACITY_WAIT)) {
            o.unset(CoreOrder.F_ME_CAPACITY_WAIT);
            capacityParked--;
        }
        if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind != CoreOrder.PK_CANCEL) {
            pendingEntries--;
        }
        o.unset(CoreOrder.F_DISPATCH_PENDING);
        o.pendingDispatchSeq = 0L;
        o.mintBehaviour = 0;
        o.pendingKind = (byte) CoreOrder.PK_NONE;
    }

    private static int kindCodeOf(final int pendingKind) {
        switch (pendingKind) {
            case CoreOrder.PK_CREATE: return DispatchKind.CREATE.code();
            case CoreOrder.PK_CANCEL: return DispatchKind.CANCEL.code();
            case CoreOrder.PK_AMEND:  return DispatchKind.AMEND.code();
            default: return -1;
        }
    }

    /** OrderAck v11: the live record's quantities, 0 when the record is gone. */
    private static long filledOf(final CoreOrder live) {
        return live == null ? 0L : live.filledQty;
    }

    private static long remainingOf(final CoreOrder live) {
        return live == null ? 0L : live.remainingQty;
    }

    private static long cumQuoteOf(final CoreOrder live) {
        return live == null ? 0L : live.cumQuoteQty;
    }

    private long holdRemaining(final CoreOrder o) {
        final Account a = ledger.account(o.userId);
        return a == null ? 0L : a.holdRemaining(o.orderId);
    }

    /** One OrderEvent per transition with a fresh eventSeq (projector idempotency key). */
    private void emitEvent(final CoreOrder o, final EventKind kind, final CoreRejectReason reason, final long lastPrice,
                           final long lastQty, final long tradeId, final long now) {
        emitEvent(o, kind, reason, lastPrice, lastQty, tradeId, now, NOT_ME_SOURCED);
    }

    private void emitEvent(final CoreOrder o, final EventKind kind, final CoreRejectReason reason, final long lastPrice,
                           final long lastQty, final long tradeId, final long now, final int meReason) {
        final long eventSeq = ledger.getEventSeq() + 1;
        ledger.setEventSeq(eventSeq);
        o.eventSeq = eventSeq;
        publishEvent(eventSeq, o, kind, reason, lastPrice, lastQty, tradeId, holdRemaining(o), now, meReason);
    }

    /**
     * The one exit of an order event: the record joins the replay ring, then the sink. Both carry the same fields, and
     * the ring is written on every member (a follower's sink emits nothing), so a replay after a leader change returns
     * what the lost broadcast carried.
     */
    private void publishEvent(final long eventSeq, final CoreOrder o, final EventKind kind, final CoreRejectReason reason,
                              final long lastPrice, final long lastQty, final long tradeId, final long holdRemaining,
                              final long now, final int meReason) {
        final long position = ledger.getLogPosition();
        final MeCause c = meCause;
        // one liquidity for the ring, the journal and the broadcast (money schema 11)
        final int liquidity = c.liquidity(o.orderId, kind == EventKind.FILL && tradeId > 0);
        eventRing.append(eventSeq, position, o, kind, reason, lastPrice, lastQty, tradeId, holdRemaining, now, meReason,
                liquidity);
        ledger.orderJournal().onOrderEvent(eventSeq, ledger.recordedGenesisId(), position, o, kind, reason, lastPrice, lastQty,
                tradeId, holdRemaining, now, meReason, liquidity,
                c.meEpoch(), c.meJournalSeq(), c.meLogPosition(), c.meTimestampUs());
        ledger.eventSink().onOrderEvent(eventSeq, position, o, kind, reason, lastPrice, lastQty, tradeId, holdRemaining, now,
                meReason, liquidity);
    }

    /** The ME record being applied (set and cleared by the engine around each trade, terminal and outcome apply). */
    public MeCause meCause() {
        return meCause;
    }

    /** D9b: the pending ME reason, once. */
    private int takeMeReason() {
        final int r = pendingMeReason;
        pendingMeReason = NOT_ME_SOURCED;
        return r;
    }

    /**
     * Money schema 11: one fill's quote term joins {@code cumQuoteQty}. The term is the ledger's own
     * ({@code FixedPoint.multiply(price, fillQty)}, truncated to 10^-8; it fits, the settle refused a trade whose full
     * notional does not). A sum that would reach or pass {@link Long#MAX_VALUE} saturates there and says so with an
     * OrderFault CUM_QUOTE_OVERFLOW whose amount is the term not counted; once saturated every later term is reported
     * the same way (a term of 0, a fill whose quote truncates to nothing, changes nothing). A value, never money: balances
     * are unaffected.
     */
    private void addCumQuote(final CoreOrder o, final long term, final long tradeId) {
        if (term != 0 && term >= Long.MAX_VALUE - o.cumQuoteQty) {
            o.cumQuoteQty = Long.MAX_VALUE;
            fault(OrderFaultKind.CUM_QUOTE_OVERFLOW, o, tradeId, term);
        } else {
            o.cumQuoteQty += term;
        }
    }

    /** 12.2: a leg may be installed only when it is newer than every leg the order has had. */
    private static boolean beltRefuses(final CoreOrder o, final long legId) {
        return legId <= Math.max(o.currentLegId, o.oldLegId);
    }

    private void fault(final OrderFaultKind kind, final CoreOrder o, final long tradeId, final long amount) {
        fault(kind, o.orderId, o.userId, o.marketId, tradeId, amount);
    }

    private void fault(final OrderFaultKind kind, final long orderId, final long userId, final int marketId, final long tradeId,
                       final long amount) {
        orderFaultCount++;
        ledger.eventSink().onOrderFault(kind, orderId, userId, marketId, tradeId, amount, ledger.getLogPosition());
    }

    /**
     * The single terminal apply (contract 3.2): release whatever the order still holds, drop its deadlines and pending
     * dispatch, emit the terminal event with the record still visible, then remove the record from every index.
     */
    private void terminalize(final CoreOrder o, final int statusCode, final EventKind kind, final CoreRejectReason cause,
                             final long lastPrice, final long lastQty, final long tradeId, final long now) {
        final CoreRejectReason reason = kind == EventKind.CANCELLED && cause == CoreRejectReason.NONE && o.has(CoreOrder.F_ADMIN_CANCEL)
                ? CoreRejectReason.CANCELLED_BY_ADMIN : cause;
        if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CREATE) {
            terminalWithPendingCreateCount++; // (R1 as an assertion): must stay 0; M11 still runs
        }
        if (o.has(CoreOrder.F_QUARANTINED)) {
            quarantinedLive--;
        }
        if (o.status == ST_PENDING_TRIGGER) {
            triggers.remove(o); // an armed order ends without ever reaching the ME
        }
        waitingIcebergs.remove(o.orderId);
        if (o.expiresAtUs > 0 && !o.has(CoreOrder.F_EXPIRY_REQUESTED)) {
            ledger.deadlines().remove(o.expiresAtUs, o.orderId, DeadlineIndex.KIND_GTD);
        }
        if (o.replaceDeadlineUs > 0) {
            ledger.deadlines().remove(o.replaceDeadlineUs, o.orderId, DeadlineIndex.KIND_REPLACE);
            o.replaceDeadlineUs = 0L;
        }
        final long outstanding = o.fillableQuantity();
        if (outstanding != 0) {
            users.get(o.userId).release(o.marketId, o.side, outstanding);
        }
        clearPending(o);
        o.unset(CoreOrder.F_REPLACE_PENDING);
        o.unset(CoreOrder.F_EXIT_WAITING);
        o.unset(CoreOrder.F_EXIT_ASKED);
        o.status = (byte) statusCode;
        o.rejectReason = (byte) reason.code();
        o.updatedAtUs = now;
        ledger.releaseOrderHold(o.userId, o.orderId, -1L);
        emitEvent(o, kind, reason, lastPrice, lastQty, tradeId, now, takeMeReason());
        if (statusCode == ST_CANCELLED || statusCode == ST_EXPIRED) {
            cancelledCount++;
        }
        // After the terminal OrderEvent, before the record leaves; one ORDER release for every terminal (an
        // armed cancel or expiry included, attempt 0), unless F_ME_RELEASED (rule 2: the floor of the order is unknown)
        // Review Q1 option (d): M11 is skipped only when the dying apply is the 64 that set or kept the flag (Table A rows
        // 7 and 8): the ME may hold a tombstone of h there, which would make the ORDER an unjournaled NOOP. Any other
        // death of a flagged order follows a journal event naming its live leg (or ending its pending command): no
        // tombstone can exist while a leg of h rests (LEG_LIVE, B0), so the ORDER is APPLIED or LEG_LIVE.
        if (o.has(CoreOrder.F_ME_RELEASED) && skipOrderRelease) {
            releaseSkippedCount++;
        } else {
            mintRelease(o.orderId, ((long) o.attempt << 2) | 3, ReleaseBacklog.SCOPE_ORDER, o);
        }
        orders.remove(o);
    }

    /**
     * B7 resolution: the ME replaced the leg; install the new leg and leave exactly its cost in the hold. A resolve by a
     * new-leg trade runs after that trade's settlement and passes its quantity as {@code settling}: the hold left is the
     * cost of what remains after it. The amend's accept held the window's worst case ({@link #amendWorstHold}), so the
     * resolve only ever releases.
     */
    private void resolveReplace(final CoreOrder o, final long newLegId, final long now, final long settling) {
        final long reserved = o.fillableQuantity();
        releaseHoldTo(o, resolvedHold(o, settling));
        o.holdAmount = o.pendingHoldTarget;
        o.price = o.pendingPrice;
        o.quantity = o.pendingQuantity;
        o.remainingQty = Math.max(0L, o.quantity - o.filledQty);
        o.currentLegId = newLegId;
        if (o.hasPendingClientOrderId()) {
            orders.adoptPendingClientId(o); // the new id is the order's; the pending field holds the old one
        }
        closeReplaceWindow(o, now, reserved);
        emitEvent(o, EventKind.REPLACED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
        clearPendingClientId(o); // the other side rides the REPLACED event only
    }

    /**
     * The hold a resolving replace leaves once {@code settling} more of the order is filled: a buy keeps
     * {@code floor(newPrice * remaining)} of the quote, a sell the remaining base quantity, where remaining is
     * {@code pendingQuantity - filledQty - settling}. Fits: the amend admitted {@code newPrice * legQty}, and remaining is
     * never above the minted leg.
     */
    private static long resolvedHold(final CoreOrder o, final long settling) {
        final long remaining = Math.max(0L, o.pendingQuantity - o.filledQty - settling);
        return o.side == SIDE_BUY ? FixedPoint.multiply(o.pendingPrice, remaining) : remaining;
    }

    /**
     * Bring the order's hold down to {@code target}: the surplus goes back to available. A resolve never takes from
     * available; a hold below the target (an invariant breach, the accept held the worst case) is left as it is and the
     * binding's B9 judges the fills it does not cover.
     */
    private void releaseHoldTo(final CoreOrder o, final long target) {
        final Account a = ledger.account(o.userId);
        if (a == null) {
            return;
        }
        final long held = a.holdRemaining(o.orderId);
        if (held > target) {
            ledger.releaseOrderHold(o.userId, o.orderId, held - target);
        }
    }

    /**
     * The hold an amend's accept must leave so that no window sequence the ME can journal needs more, R the old leg's
     * remaining, L the new leg's quantity ({@code newQty - filledQty}), op and np the old and new prices, m = min(R, L):
     * a buy holds {@code max(floor(op*R), floor(np*L), floor(op*m + np*(L-m)))} of the quote, a sell {@code max(R, L)}.
     * Returns -1 when the sum does not fit a long.
     *
     * <p>Proof (buy). The window fills w of the old leg at prices p_i <= op, costing sum floor(p_i*q_i) <= floor(op*w).
     * The ME answers the amend from the old leg's remaining R - w: w = 0 places L, 0 < w < L places L - w (newQty less
     * what the window took), w >= L places nothing and cancels the old leg; a remaining above the expected one is
     * refused. A placed leg needs floor(np*(L-w)) at the resolve, and its fills at prices <= np cost at most that. So the
     * order needs floor(op*R) (the old leg may fill completely and nothing is placed) and, for every w in [0, m],
     * floor(op*w) + floor(np*(L-w)) <= floor(op*w + np*(L-w)). That argument is linear in w, so on [0, m] it is at most
     * its value at w = 0 (np*L) or at w = m, and floor is monotone. One floor over the sum is needed: the two floors
     * taken separately at w = m can be one raw unit below an interior w when tick*lot is not a whole raw unit. The bound
     * over-holds by at most one raw unit, released at the resolve. A sell's hold is in base: max(R, L) by the same cases.</p>
     */
    private static long amendWorstHold(final int side, final long op, final long np, final long r, final long l) {
        if (side != SIDE_BUY) {
            return Math.max(r, l);
        }
        final long m = Math.min(r, l);
        final long s = FixedPoint.SCALE_FACTOR;
        // floor((op*m + np*(l-m)) / S) = floor(op*m/S) + floor(np*(l-m)/S) + carry of the two remainders (0 or 1);
        // (a*b) mod S = ((a mod S) * (b mod S)) mod S, and both factors are below 10^8, so the remainders fit
        final long carry = ((op % s) * (m % s) % s + (np % s) * ((l - m) % s) % s) / s;
        try {
            final long sum = Math.addExact(Math.addExact(FixedPoint.multiply(op, m), FixedPoint.multiply(np, l - m)), carry);
            return Math.max(Math.max(FixedPoint.multiply(op, r), FixedPoint.multiply(np, l)), sum);
        } catch (final ArithmeticException overflow) {
            return -1L; // FixedPoint.OverflowException or the sum: the accept refuses it as too large
        }
    }

    /** B7 abort: the ME refused the amend; give back exactly the top-up its accept took, the order stays live on the old leg. */
    private void abortReplace(final CoreOrder o, final CoreRejectReason reason, final long now) {
        if (o.pendingHoldDelta > 0) {
            ledger.releaseOrderHold(o.userId, o.orderId, o.pendingHoldDelta);
        }
        if (o.hasPendingClientOrderId()) {
            orders.releasePendingClientId(o); // the refused id is free again; the field keeps it for the event
        }
        closeReplaceWindow(o, now, o.fillableQuantity());
        emitEvent(o, EventKind.REPLACED, reason, 0L, 0L, 0L, now, takeMeReason());
        clearPendingClientId(o); // the other side rides the REPLACED event only
    }

    private static void clearPendingClientId(final CoreOrder o) {
        o.pendingClientOrderIdHigh = 0L;
        o.pendingClientOrderIdLow = 0L;
    }

    private void closeReplaceWindow(final CoreOrder o, final long now, final long reserved) {
        if (reserved != o.remainingQty) {
            users.get(o.userId).release(o.marketId, o.side, reserved - o.remainingQty);
        }
        if (o.replaceDeadlineUs > 0) {
            ledger.deadlines().remove(o.replaceDeadlineUs, o.orderId, DeadlineIndex.KIND_REPLACE);
            o.replaceDeadlineUs = 0L;
        }
        o.pendingPrice = 0L;
        o.pendingQuantity = 0L;
        o.pendingHoldDelta = 0L;
        o.pendingHoldTarget = 0L;
        o.oldLegId = 0L;
        o.pendingLegQty = 0L;
        o.pendingExpectedOldRemaining = 0L;
        o.unset(CoreOrder.F_REPLACE_PENDING);
        o.status = (byte) (o.filledQty > 0 ? ST_PARTIALLY_FILLED : ST_NEW);
        o.updatedAtUs = now;
    }

    /**
     * What maxOpenOrders bounds: the live orders, and the ended ones whose release the matching engine has not confirmed. Such
     * an order holds its place, because its entry in the backlog takes memory for as long as the matching engine is silent.
     */
    public int openOrderPlaces() {
        return orders.size() + backlog.ended();
    }

    private void countRejected(final CoreRejectReason reason, final long now) {
        rejectedCount++;
        if (reason == CoreRejectReason.TOO_MANY_OPEN_ORDERS) {
            ledger.limitRefusals().openOrder(now);
        } else if (reason == CoreRejectReason.TOO_MANY_PENDING_REQUESTS) {
            ledger.limitRefusals().rememberedRequest(now);
        }
    }

    private void reject(final CoreEventSink sink, final CreateOrderCommand c, final CoreRejectReason reason, final long detail,
                        final long now, final boolean remember) {
        countRejected(reason, now);
        sink.onOrderReject(c.correlationId, c.requestIdHigh, c.requestIdLow, c.userId, 0L, c.marketId, T_CREATE, reason, 255,
                detail, now);
        if (remember) {
            remember(c.userId, c.requestIdHigh, c.requestIdLow, c.fingerprint(), now, RequestTable.KIND_CREATE, 0L, reason.code());
        }
    }

    /**
     * The decision remembered under this key, or null when there is none. A decision is over at its deadline exactly, not
     * when a sweep reaches it: a row that is due is dropped here with its deadline, so what a repeat gets depends on log time
     * alone and never on the progress of a backlog.
     *
     * <p>While the exchange is held or sealed nothing is dropped, and the time of the hold does not count: a decision that was
     * alive when it began is given until the lift, which gives it the rest of its time.</p>
     */
    public RequestTable.Entry decided(final long userId, final long high, final long low) {
        final RequestTable.Entry seen = requests.get(userId, high, low);
        if (seen == null || seen.expiresAtUs > ledger.requestTime()) {
            return seen;
        }
        if (ledger.deadlinesStandStill()) {
            return null;
        }
        requests.expire(seen.requestSeq);
        ledger.deadlines().remove(seen.expiresAtUs, seen.requestSeq, DeadlineIndex.KIND_REQUEST_TTL);
        return null;
    }

    /**
     * Whether the table is at the bound of the limits record, for a request that may use the reserve or for one that may not.
     * It counts what the table holds, rows that are due and wait for a sweep included, so it is the bound of the memory. A
     * request refused for it is not remembered and changed nothing: the same requestId works once there is room.
     */
    public boolean noRoomFor(final boolean reserve) {
        return requests.size() >= ledger.limits().roomForRequests(reserve);
    }

    private void remember(final long userId, final long high, final long low, final long fingerprint, final long now,
                          final int kind, final long orderId, final int reason) {
        // the time is the limits record's for this kind at this log position (named in ms, converted into cluster units);
        // one too long for the clock means "never", not "at once" (ClusterTime saturates)
        final ClusterTime t = time();
        final long expiresAt = t.plus(now, t.millis(RequestTable.isMoney(kind)
                ? ledger.limits().moneyRequestTtlMs() : ledger.limits().orderRequestTtlMs()));
        final long requestSeq = requests.put(userId, high, low, fingerprint, expiresAt, kind, orderId, reason);
        ledger.deadlines().add(expiresAt, requestSeq, DeadlineIndex.KIND_REQUEST_TTL);
    }

    /**
     * The remembered requests are kept {@code longer} (cluster units): the time in which an exchange was held or its
     * cluster did not run does not count, or the first sweep after it would forget them all and a repeated command would be
     * booked twice. One offset in the table and one in the index, whatever the number of requests.
     */
    public void keepRequestsFor(final long longer) {
        requests.keep(longer);
        ledger.deadlines().keepRequests(longer);
    }

    private static CoreRejectReason reasonOf(final int code) {
        for (final CoreRejectReason r : CoreRejectReason.values()) {
            if (r.code() == code) {
                return r;
            }
        }
        return CoreRejectReason.INVALID;
    }

    private static OrderStatus statusOf(final CoreOrder o) {
        final OrderStatus s = OrderStatus.fromCode(o.status);
        return s == null ? OrderStatus.PENDING_NEW : s;
    }

    /**
     * {@code floor(value * bps / 10000)} for {@code value >= 0} and {@code bps >= 0}, exact, without overflow: a product
     * above Long.MAX_VALUE saturates to Long.MAX_VALUE (a collar that wide admits every representable deviation).
     * A negative argument is a caller bug and throws: both callers pass only {@code lastTradePrice > 0} and
     * {@code priceCollarBps > 0}, so the throw is unreachable from the apply path.
     */
    static long bps(final long value, final int bps) {
        if (value < 0 || bps < 0) {
            throw new IllegalArgumentException("bps(" + value + ", " + bps + "): negative argument");
        }
        final long whole = value / 10_000L;
        final long part = ((value % 10_000L) * bps) / 10_000L; // (value % 10000) * bps < 10000 * 2^31: no overflow
        if (bps != 0 && whole > (Long.MAX_VALUE - part) / bps) {
            return Long.MAX_VALUE;
        }
        return whole * bps + part;
    }

    // ---------------------------------------------------------------- CancelOrder

    public void applyCancel(final CancelOrderCommand c, final long timestamp) {
        c.admin = false;
        cancelApply(c, timestamp);
    }

    /**
     * AdminCancelOrder (90): the owner's cancel, sent by an ADMIN, and only while the gate has CANCELS_ONLY. A repeat of a
     * decided request id keeps its answer after the opening too. A quarantined order is refused as for its owner: its way
     * out is {@link #applyQuarantineExit}, which refuses every other order, so neither command can do the other's work.
     */
    public CoreRejectReason applyAdminCancel(final CancelOrderCommand c, final long timestamp) {
        c.admin = true;
        return cancelApply(c, timestamp);
    }

    /** The reason of the refusal, NONE when the cancel was acknowledged. */
    private CoreRejectReason cancelApply(final CancelOrderCommand c, final long timestamp) {
        if (ledger.refuseUnconfigured()) {
            return CoreRejectReason.GATE_CLOSED;
        }
        final CoreRejectReason answer = cancelBody(c, timestamp);
        endApply();
        return answer;
    }

    private CoreRejectReason cancelBody(final CancelOrderCommand c, final long timestamp) {
        ledger.observeLogTime(timestamp);
        final long now = ledger.getLastLogTime();
        final CoreEventSink sink = ledger.eventSink();
        final boolean hasRequest = c.requestIdHigh != 0 || c.requestIdLow != 0;
        final int requestKind = c.admin ? RequestTable.KIND_ADMIN_CANCEL : RequestTable.KIND_CANCEL;
        if (c.admin) {
            if (!hasRequest) {
                return rejectCancel(sink, c, c.orderId, CoreRejectReason.MISSING_REQUEST_ID, now);
            }
            if (c.userId <= 0 || c.orderId <= 0) {
                return rejectCancel(sink, c, c.orderId, CoreRejectReason.INVALID, now);
            }
        }
        if (hasRequest) {
            final RequestTable.Entry seen = decided(c.userId, c.requestIdHigh, c.requestIdLow);
            if (seen != null) {
                if (!seen.matches(requestKind, c.fingerprint())) {
                    return rejectCancel(sink, c, c.orderId, CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, now);
                }
                if (seen.reason != 0) {
                    return rejectCancel(sink, c, seen.orderId, reasonOf(seen.reason), now);
                }
                final CoreOrder live = orders.get(seen.orderId);
                sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, seen.orderId, c.userId,
                        live == null ? 0 : live.marketId, OrderStatus.PENDING_CANCEL, true,
                        live == null ? 0 : live.holdAssetId, live == null ? 0L : live.holdAmount, now, live == null ? 0L : live.eventSeq,
                        filledOf(live), remainingOf(live), cumQuoteOf(live));
                return CoreRejectReason.NONE;
            }
        }
        // A cancel too: while the exchange is held "cancelled" could be untrue, and it
        // would send a new command after the hold
        final CoreRejectReason heldBack = ledger.orderRefusal();
        if (heldBack != null) {
            return rejectCancel(sink, c, c.orderId, heldBack, now);
        }
        if (c.admin && !cancelsOnly()) {
            return rejectCancel(sink, c, c.orderId, CoreRejectReason.NOT_CANCELS_ONLY, now);
        }
        long orderId = c.orderId;
        if (orderId == 0) {
            // only an order's accepted id names it: the id an open replace reserves is no cancel handle until the
            // replace resolves (UNKNOWN_ORDER, as an id no order has)
            orderId = orders.acceptedByClientId(c.userId, c.origClientOrderIdHigh, c.origClientOrderIdLow);
        }
        final CoreOrder o = orderId == 0 ? null : orders.get(orderId);
        if (o == null) {
            return rejectCancel(sink, c, orderId, CoreRejectReason.UNKNOWN_ORDER, now);
        }
        if (o.userId != c.userId) {
            return rejectCancel(sink, c, orderId, CoreRejectReason.NOT_OWNER, now);
        }
        if (o.isTerminal() || o.has(CoreOrder.F_QUARANTINED)) {
            return rejectCancel(sink, c, orderId, CoreRejectReason.NOT_OPEN, now);
        }
        if (o.has(CoreOrder.F_CANCEL_PENDING)) {
            // already pending: acknowledged, never a second ME command
            sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, orderId, c.userId, o.marketId,
                    OrderStatus.PENDING_CANCEL, true, o.holdAssetId, o.holdAmount, now, o.eventSeq,
                    o.filledQty, o.remainingQty, o.cumQuoteQty);
            return CoreRejectReason.NONE;
        }
        if (hasRequest && noRoomFor(true)) {
            return rejectCancel(sink, c, orderId, CoreRejectReason.TOO_MANY_PENDING_REQUESTS, now);
        }
        final boolean held = cannotTrade(o) && endsWait();
        final boolean ends = cannotTrade(o) && !held;
        o.set(CoreOrder.F_CANCEL_PENDING);
        if (c.admin) {
            o.set(CoreOrder.F_ADMIN_CANCEL);
        }
        o.updatedAtUs = now;
        final boolean mint = !ends && !held && !o.has(CoreOrder.F_DISPATCH_PENDING) && o.currentLegId != 0;
        if (hasRequest) {
            remember(c.userId, c.requestIdHigh, c.requestIdLow, c.fingerprint(), now, requestKind, orderId, 0);
        }
        // v11 quantities after the apply: an order that ends in this apply has nothing remaining; an iceberg keeps its fills
        sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, orderId, c.userId, o.marketId,
                OrderStatus.PENDING_CANCEL, false, o.holdAssetId, o.holdAmount, now, o.eventSeq,
                o.filledQty, ends ? 0L : o.remainingQty, o.cumQuoteQty);
        if (ends) {
            // C8: an armed order or an iceberg waiting for its next slice has nothing at the ME; it ends here
            terminalize(o, ST_CANCELLED, EventKind.CANCELLED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
        } else if (held) {
            hold(o);
        } else if (mint) {
            // a leg is resting at the ME: mint the cancel now (C8b); while the create is unresolved the flag
            // alone is recorded and the cancel is minted when the ACK lands (3.3)
            mintCancel(o, now);
        } else if (cancelsOnly()) {
            forgetCommand(o);
        }
        return CoreRejectReason.NONE;
    }

    private CoreRejectReason rejectCancel(final CoreEventSink sink, final CancelOrderCommand c, final long orderId,
                              final CoreRejectReason reason, final long now) {
        countRejected(reason, now);
        sink.onOrderReject(c.correlationId, c.requestIdHigh, c.requestIdLow, c.userId, orderId, 0,
                c.admin ? T_ADMIN_CANCEL : T_CANCEL, reason, 255, orderId, now);
        return reason;
    }

    // ---------------------------------------------------------------- admin: risk config, breaker, tick

    public void applyRiskConfigSet(final RiskConfigSetCommand c, final long timestamp) {
        if (ledger.refuseUnconfigured() || ledger.refusedByHold(T_RISK, c.correlationId, timestamp)) {
            return;
        }
        ledger.observeLogTime(timestamp);
        final CoreEventSink sink = ledger.eventSink();
        if (ledger.coreConfig().market(c.marketId) == null) {
            sink.onAdminAck(c.correlationId, T_RISK, AdminResult.REJECTED, CoreRejectReason.UNKNOWN_MARKET.code(), c.configVersion);
            return;
        }
        if (!MarketRisk.valid(c.minQuantity, c.maxQuantity, c.minNotional, c.maxNotional, c.priceCollarBps, c.maxOrdersPerSec,
                c.maxOrdersPerMin, c.maxOpenOrders, c.maxPositionPerMarket, c.marketBuySlippageBps)) {
            sink.onAdminAck(c.correlationId, T_RISK, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), c.configVersion);
            return;
        }
        final MarketRisk m = markets[c.marketId];
        final boolean same = m.sameConfig(c.minQuantity, c.maxQuantity, c.minNotional, c.maxNotional, c.priceCollarBps,
                c.maxOrdersPerSec, c.maxOrdersPerMin, c.maxOpenOrders, c.maxPositionPerMarket, c.marketBuySlippageBps);
        if (c.configVersion == m.configVersion && same && c.configVersion != 0) {
            sink.onAdminAck(c.correlationId, T_RISK, AdminResult.DUPLICATE, 0, m.configVersion);
            return;
        }
        if (c.configVersion <= m.configVersion) {
            sink.onAdminAck(c.correlationId, T_RISK, AdminResult.STALE, 0, m.configVersion);
            return;
        }
        if (m.configVersion != 0 && ledger.catalogGenesisHeld()) {
            sink.onAdminAck(c.correlationId, T_RISK, AdminResult.REJECTED, CoreRejectReason.GATE_CLOSED.code(), m.configVersion);
            return;
        }
        // A tighter limit must cover every position already reachable by admitted orders.
        if (c.maxPositionPerMarket < m.maxPositionPerMarket) {
            for (final UserRisk u : users.values()) {
                if (!u.withinLimit(c.marketId, c.maxPositionPerMarket)) {
                    sink.onAdminAck(c.correlationId, T_RISK, AdminResult.REJECTED,
                            CoreRejectReason.POSITION_LIMIT.code(), c.configVersion);
                    return;
                }
            }
        }
        m.applyConfig(c.configVersion, c.minQuantity, c.maxQuantity, c.minNotional, c.maxNotional, c.priceCollarBps,
                c.maxOrdersPerSec, c.maxOrdersPerMin, c.maxOpenOrders, c.maxPositionPerMarket, c.marketBuySlippageBps);
        sink.onAdminAck(c.correlationId, T_RISK, AdminResult.ACCEPTED, 0, m.configVersion);
        sink.onConfigApplied(ConfigKind.RISK, c.marketId, m.configVersion, ledger.getLogPosition());
        ledger.configApplied(timestamp);
    }

    /** The first risk record of a market that was just added to the catalog, with its breaker as at a genesis. */
    public void listMarket(final int marketId, final RiskConfigSetCommand c) {
        final MarketRisk m = markets[marketId];
        m.applyConfig(c.configVersion, c.minQuantity, c.maxQuantity, c.minNotional, c.maxNotional, c.priceCollarBps,
                c.maxOrdersPerSec, c.maxOrdersPerMin, c.maxOpenOrders, c.maxPositionPerMarket, c.marketBuySlippageBps);
        m.haltedBy = HaltedBy.NONE;
    }

    public void applyCircuitBreaker(final long correlationId, final int marketId, final boolean trip, final long timestamp) {
        if (ledger.refuseUnconfigured() || ledger.refusedByHold(T_BREAKER, correlationId, timestamp)) {
            return;
        }
        ledger.observeLogTime(timestamp);
        final CoreEventSink sink = ledger.eventSink();
        if (ledger.coreConfig().market(marketId) == null) {
            sink.onAdminAck(correlationId, T_BREAKER, AdminResult.REJECTED, CoreRejectReason.UNKNOWN_MARKET.code(), 0L);
            return;
        }
        final MarketRisk m = markets[marketId];
        // an operator's halt takes over an automatic one
        if (m.haltedBy == (trip ? HaltedBy.OPERATOR : HaltedBy.NONE)) {
            sink.onAdminAck(correlationId, T_BREAKER, AdminResult.DUPLICATE, 0, 0L);
            return;
        }
        m.haltedBy = trip ? HaltedBy.OPERATOR : HaltedBy.NONE;
        sink.onAdminAck(correlationId, T_BREAKER, AdminResult.ACCEPTED, 0, 0L);
        ledger.admissionChanged(marketId);
    }

    /** A CircuitBreaker whose reason is not MANUAL: only this core halts a market automatically, nobody sends it. */
    public void refuseCircuitBreakerReason(final long correlationId, final long timestamp) {
        if (ledger.refuseUnconfigured()) {
            return;
        }
        ledger.observeLogTime(timestamp);
        ledger.eventSink().onAdminAck(correlationId, T_BREAKER, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0L);
    }

    // ---------------------------------------------------------------- a market that works, halts and reopens

    /** Orders of {@code marketId} may reach the ME: the gates admit it and its breaker is not tripped. */
    public boolean working(final int marketId) {
        return ledger.gate().admits(marketId) && ledger.coreConfig().market(marketId) != null && !markets[marketId].breakerTripped();
    }

    /**
     * Why a closed gate refuses a create or an amend: a start check and its findings by name; NO_MATCHING, which says "send
     * it again", only when nothing else closes the global gate or the market's own; the rest as GATE_CLOSED.
     */
    private CoreRejectReason entryRefusal(final int marketId) {
        final OrderEntryGate gate = ledger.gate();
        return gate.has(OrderEntryGate.GLOBAL, GateReason.CORE_BEHIND) ? CoreRejectReason.CORE_BEHIND
                : gate.has(OrderEntryGate.GLOBAL, GateReason.MATCH_BEHIND) ? CoreRejectReason.MATCH_BEHIND
                : gate.has(OrderEntryGate.GLOBAL, GateReason.START_CHECK) ? CoreRejectReason.START_CHECK
                : gate.hasOnly(OrderEntryGate.GLOBAL, GateReason.NO_MATCHING) && gate.reasons(marketId) == 0
                        ? CoreRejectReason.NO_MATCHING
                : CoreRejectReason.GATE_CLOSED;
    }

    /**
     * {@link #working} as if no start check ran: the market is not halted. A start check stops everything a halt stops,
     * but it ends without a reopening: nothing moved the price while it ran, so a stop is judged at the first tick after.
     */
    private boolean notHalted(final int marketId) {
        return ledger.gate().admitsAfterCheck(marketId) && ledger.coreConfig().market(marketId) != null
                && !markets[marketId].breakerTripped();
    }

    /**
     * A gate or a breaker changed ({@link CoreEngine#admissionChanged}): compare every market it can move ({@code marketId}
     * 0 moves all) with what it was. A market that was halted and is not any more has reopened: its stops wait for the first
     * trade. The icebergs that ran out of their slice while their market did not work (a halt, or a start check) get the
     * next one here, in ascending orderId over all markets that work now.
     */
    public void workingChanged(final int marketId) {
        final int from = marketId == OrderEntryGate.GLOBAL ? 1 : marketId;
        final int to = marketId == OrderEntryGate.GLOBAL ? ledger.coreConfig().marketSlots() - 1 : marketId;
        for (int id = from; id <= to; id++) {
            final boolean works = notHalted(id);
            if (works && !working[id]) {
                final MarketRisk m = markets[id];
                if (m.stopsWaitTradeId == MarketRisk.NEVER_WORKED) {
                    m.stopsWaitTradeId = 0L; // the first opening after a genesis
                } else {
                    m.stopsWait = true;
                    m.stopsWaitTradeId = m.lastTradeId;
                    reopenedCount++;
                }
            }
            working[id] = works;
            publishMarketState(id);
            sweepHeld(id);
        }
        if (waitingIcebergs.isEmpty()) {
            return;
        }
        boolean refilled = false;
        for (final Long id : waitingIcebergs.toArray(new Long[0])) {
            final CoreOrder o = orders.get(id);
            if (working(o.marketId) && !o.has(CoreOrder.F_CANCEL_PENDING)) {
                waitingIcebergs.remove(id);
                refill(o, ledger.getLastLogTime());
                refilled = true;
            }
        }
        if (refilled) {
            capacityRule(); // the refills are pending commands like any other
            refreshGauges();
        }
    }

    private void publishMarketState(final int id) {
        breakerGauge[id] = markets[id].breakerTripped() ? 1 : 0;
        gateReasonsGauge[id] = ledger.gate().reasons(id);
        stopsWaitGauge[id] = markets[id].stopsWait ? 1 : 0;
    }

    /** A live iceberg whose slice is used up, with nothing of it at the ME: it gets its next slice when its market reopens. */
    private static boolean waitsForRefill(final CoreOrder o) {
        return !o.has(CoreOrder.F_QUARANTINED) && o.status != ST_PENDING_TRIGGER && cannotTrade(o);
    }

    /** A forwarder top-of-book tick: state only; a bookVersion at or below the stored one is stale (K4). */
    public void applyMarketTick(final int marketId, final long bookVersion, final long bestBid, final long bestAsk,
                                final long lastTradePrice, final long lastTradeId, final long meEpoch, final long timestamp) {
        if (ledger.refusedByHold(com.openexchange.core.infrastructure.generated.MarketTickDecoder.TEMPLATE_ID, 0L, timestamp)) {
            return;
        }
        tickBody(marketId, bookVersion, bestBid, bestAsk, lastTradePrice, lastTradeId, meEpoch, timestamp);
        endApply();
    }

    private void tickBody(final int marketId, final long bookVersion, final long bestBid, final long bestAsk,
                          final long lastTradePrice, final long lastTradeId, final long meEpoch, final long timestamp) {
        ledger.observeLogTime(timestamp);
        // A tick counts only from the bound ME epoch; nothing is live before the bind
        final long bound = ledger.feed().boundMeEpoch();
        if (bound == 0) {
            ledger.feed().countTickUnbound();
            return;
        }
        if (meEpoch != bound) {
            ledger.feed().countTickEpochDrop();
            return;
        }
        if (ledger.coreConfig().market(marketId) == null) {
            invalidTickCount++; // An unknown market is part of the validation, counted like the rest
            return;
        }
        if (bestBid < 0 || bestAsk < 0 || lastTradePrice < 0 || lastTradeId < 0 || (bestBid > 0 && bestAsk > 0 && bestBid >= bestAsk)) {
            invalidTickCount++; // A malformed or crossed quote is a counted drop, never applied
            return;
        }
        final MarketRisk m = markets[marketId];
        if (bookVersion <= m.bookVersion) {
            staleTicks++;
            return;
        }
        tickAppliedCount++;
        m.bookVersion = bookVersion;
        m.bestBid = bestBid;
        m.bestAsk = bestAsk;
        m.lastTickTs = ledger.getLastLogTime();
        if (lastTradeId > m.lastTradeId && lastTradePrice > 0) {
            m.lastTradeId = lastTradeId;
            m.lastTradePrice = lastTradePrice;
            m.lastTradeTime = ledger.getLastLogTime();
        }
        if (held[marketId] && !endsWait()) {
            endHeld(marketId, ledger.getLastLogTime());
        }
        if (!working(marketId)) {
            return; // stops wait: the quote is kept, nothing is judged against it
        }
        if (m.stopsWait) {
            if (m.lastTradeId <= m.stopsWaitTradeId) {
                return; // reopened, and nothing traded yet: a quote alone may be far from any price
            }
            m.stopsWait = false;
            m.stopsWaitTradeId = 0L;
            publishMarketState(marketId);
        }
        evaluateTriggers(marketId, m.bestBid, m.bestAsk, ledger.getLastLogTime());
    }

    /** Step 4-5: stops and trailing orders of one market against the new quote; fire in ascending orderId. */
    private void evaluateTriggers(final int marketId, final long bid, final long ask, final long now) {
        final org.agrona.collections.LongArrayList fired = firedScratch;
        fired.clear();
        triggers.collectFiredStops(marketId, bid, ask, fired);
        final org.agrona.collections.LongArrayList trailing = trailingScratch;
        trailing.clear();
        triggers.collectTrailing(marketId, trailing);
        for (int i = 0; i < trailing.size(); i++) {
            final CoreOrder o = orders.get(trailing.getLong(i));
            if (o == null) {
                continue;
            }
            final long quote = o.side == SIDE_SELL ? bid : ask;
            if (quote <= 0) {
                continue; // no quote on the side this order watches
            }
            if (o.trailingArmPrice == 0) {
                o.trailingArmPrice = quote; // first valid quote arms it; no trigger on the arming tick
                o.updatedAtUs = now;
            } else if (o.side == SIDE_SELL ? quote > o.trailingArmPrice : quote < o.trailingArmPrice) {
                o.trailingArmPrice = quote; // a new extreme: the advance consumes the tick
                o.updatedAtUs = now;
            } else if ((o.side == SIDE_SELL ? o.trailingArmPrice - quote : quote - o.trailingArmPrice) >= o.trailingDelta) {
                fired.addLong(o.orderId);
            }
        }
        if (fired.isEmpty()) {
            return;
        }
        final int n = fired.size();
        final long[] ids = idScratch(n);
        for (int i = 0; i < n; i++) {
            ids[i] = fired.getLong(i);
        }
        Arrays.sort(ids, 0, n);
        for (int i = 0; i < n; i++) {
            final CoreOrder o = orders.get(ids[i]);
            if (o != null && o.status == ST_PENDING_TRIGGER) {
                fire(o, now);
            }
        }
    }

    private long[] idScratch(final int size) {
        if (idScratch.length < size) {
            idScratch = new long[Math.max(size, 2 * idScratch.length)];
        }
        return idScratch;
    }

    /** The armed parent becomes the working order of its child; one CREATE with a payload derived from the record. */
    private void fire(final CoreOrder o, final long now) {
        triggers.remove(o);
        o.status = (byte) ST_PENDING_NEW;
        nextCommand(o, CoreOrder.PK_CREATE);
        o.updatedAtUs = now;
        final boolean marketChild = meOrderType(o) == TYPE_MARKET;
        if (marketChild) {
            o.protectionPrice = protectionPrice(markets[o.marketId], o.side); // the quote of the tick that fires it
        }
        o.budget = marketChild && o.side == SIDE_BUY ? holdRemaining(o) : 0L; // K11 #1: the BUY child spends the hold
        triggeredCount++;
        dispatch(ledger.eventSink(), o);
        emitEvent(o, EventKind.TRIGGERED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
    }

    // ---------------------------------------------------------------- the sweep

    /** A deadline popped by the single sweep (one-shot): GTD expiry, a slow replace, a requestId TTL, or held orders. */
    public void onDeadline(final long deadlineUs, final long id, final int kind, final long now) {
        deadlineBody(deadlineUs, id, kind, now);
        endApply();
    }

    private void deadlineBody(final long deadlineUs, final long id, final int kind, final long now) {
        switch (kind) {
            case DeadlineIndex.KIND_GTD: {
                final CoreOrder o = orders.get(id);
                if (o == null || o.isTerminal() || o.expiresAtUs != deadlineUs || o.has(CoreOrder.F_EXPIRY_REQUESTED)) {
                    return;
                }
                if (cannotTrade(o) && !o.has(CoreOrder.F_QUARANTINED)) {
                    if (endsWait()) {
                        o.set(CoreOrder.F_EXPIRY_REQUESTED);
                        o.set(CoreOrder.F_CANCEL_PENDING);
                        o.updatedAtUs = now;
                        hold(o);
                        break;
                    }
                    o.set(CoreOrder.F_EXPIRY_REQUESTED);
                    terminalize(o, ST_EXPIRED, EventKind.EXPIRED, CoreRejectReason.NONE, 0L, 0L, 0L, now); // R12
                    break;
                }
                o.set(CoreOrder.F_EXPIRY_REQUESTED);
                o.set(CoreOrder.F_CANCEL_PENDING);
                o.updatedAtUs = now;
                if (!o.has(CoreOrder.F_DISPATCH_PENDING) && o.currentLegId != 0 && !o.has(CoreOrder.F_QUARANTINED)) {
                    mintCancel(o, now);
                } else if (cancelsOnly()) {
                    forgetCommand(o);
                }
                // the create is unresolved: the single cancel is minted when the ACK lands (C9 + C8b)
                break;
            }
            case DeadlineIndex.KIND_REPLACE: {
                final CoreOrder o = orders.get(id);
                if (o != null && o.has(CoreOrder.F_REPLACE_PENDING) && o.replaceDeadlineUs == deadlineUs) {
                    // observability only (B5, D6): the durable outcome resolves the window. Re-armed while the window
                    // stays open, so a stuck replace keeps ticking (one entry per open window, derivable from the record).
                    // The next one is the first window end after now: windows that ended while no sweep ran count once.
                    replaceSlowCount++;
                    final long ended = (now - deadlineUs) / replaceWindow * replaceWindow;
                    o.replaceDeadlineUs = time().plus(deadlineUs + ended, replaceWindow);
                    ledger.deadlines().add(o.replaceDeadlineUs, o.orderId, DeadlineIndex.KIND_REPLACE);
                }
                break;
            }
            case DeadlineIndex.KIND_REQUEST_TTL:
                requests.expire(id);
                break;
            case DeadlineIndex.KIND_HELD:
                if (held[(int) id] && !endsWait()) { // else a tick was first, or another check opened, whose end says it again
                    endHeld((int) id, now);
                }
                break;
            default:
                break;
        }
    }

    // ---------------------------------------------------------------- feed (bridge) events

    /**
     * One exactly-next 61 or 62 entry (MeJournalTrade, one entry of MeJournalTradeBatch; contract 3.1). The tradeId must be {@code lastAppliedTradeId + 1}
     * (an exactly-next entry can never have been applied already, so {@code tradeId <= last} is refused loudly too), and
     * every SettleRejected carries {@code journalPosition = journalSeq}. Returns false on a refusal (nothing mutated).
     */
    public boolean applyTradeV3(final long journalSeq, final long egressSeq, final long tradeId, final int marketId,
                                final long takerLegId, final long takerUserId, final long makerLegId, final long makerUserId,
                                final long price, final long quantity, final boolean takerIsBuy, final long meTimestamp,
                                final long takerOmsOrderId, final long makerOmsOrderId, final long meEpoch, final long timestamp) {
        ledger.observeLogTime(timestamp);
        final long last = ledger.getLastAppliedTradeId();
        if (tradeId != last + 1) {
            tradeGapCount++;
            ledger.eventSink().onSettleRejected(tradeId, marketId, journalSeq, SettleRejectReason.TRADE_GAP, last + 1);
            return false;
        }
        final boolean applied = tradeBody(journalSeq, tradeId, marketId, takerLegId, takerUserId, makerLegId, makerUserId, price,
                quantity, takerIsBuy, takerOmsOrderId, makerOmsOrderId, timestamp);
        if (applied) {
            endApply();
        }
        return applied;
    }

    /** The apply of a dense trade; {@code journalPosition} is what a settle refusal echoes. */
    private boolean tradeBody(final long journalPosition, final long tradeId, final int marketId, final long takerLegId,
                              final long takerUserId, final long makerLegId, final long makerUserId, final long price,
                              final long quantity, final boolean takerIsBuy, final long takerOmsOrderId, final long makerOmsOrderId,
                              final long timestamp) {
        final long now = ledger.getLastLogTime();
        // 1. judge the whole trade before anything moves: the trade's own fields, then its binding to core's orders
        final SettleCommand sc = settleCommand;
        sc.reset();
        sc.setJournalPosition(journalPosition);
        sc.setTradeId(tradeId);
        sc.setMarketId(marketId);
        sc.setTakerOrderId(takerOmsOrderId);
        sc.setTakerUserId(takerUserId);
        sc.setMakerOrderId(makerOmsOrderId);
        sc.setMakerUserId(makerUserId);
        sc.setPrice(price);
        sc.setQuantity(quantity);
        sc.setTakerIsBuy(takerIsBuy);
        if (!ledger.admitSettle(sc, timestamp)) {
            return false; // refused before any mutation (SettleRejected emitted); the order accounting stays untouched too
        }
        final int unbound = bind(marketId, takerOmsOrderId, takerLegId, takerUserId, makerOmsOrderId, makerLegId, makerUserId,
                price, quantity, takerIsBuy);
        if (unbound != 0) {
            tradeUnboundCount[unbound / 10]++;
            ledger.refuseSettle(sc, TRADE_NOT_BOUND, unbound);
            return false; // nothing moved: no balance, hold, order, risk, market reference or journal state
        }
        // 2. money, for the full trade quantity, out of the two holds the binding judged
        ledger.applySettle(sc, timestamp);
        if (tradeId > markets[marketId].lastTradeId) {
            markets[marketId].lastTradeId = tradeId; // The collar reference follows settled trades
            markets[marketId].lastTradePrice = price;
            markets[marketId].lastTradeTime = ledger.getLastLogTime();
        }
        // 3. the two core orders, on the leg case the binding found (distinct orders: the taker's apply leaves the maker's
        // record as the binding saw it)
        applyFill(boundTaker, boundTakerCase, takerLegId, price, quantity, tradeId, now);
        applyFill(boundMaker, boundMakerCase, makerLegId, price, quantity, tradeId, now);
        boundTaker = null;
        boundMaker = null;
        return true;
    }

    /**
     * The binding of one trade to core's own orders (the rows B1-B10), judged before anything moves. Reads the order
     * table, the accounts' holds and the recorded catalog only; mutates nothing but the result fields
     * {@link #boundTaker}, {@link #boundMaker} and their leg cases. Returns 0 when every row holds for both sides, else
     * the first failing row as {@code row * 10 + side} (side 1 taker, 2 maker, 0 for the trade-level rows B5 and B10).
     * Rows are judged in the order B1, B5, B2, B3, B4, B6, B7, B8, B9, B10, the taker before the maker in each: B5 is
     * judged before B4 because one order can carry only one side, so B4 would always hide it.
     */
    private int bind(final int marketId, final long takerOms, final long takerLeg, final long takerUser, final long makerOms,
                     final long makerLeg, final long makerUser, final long price, final long quantity, final boolean takerIsBuy) {
        boundTaker = null;
        boundMaker = null;
        final CoreOrder t = orders.get(takerOms);
        if (t == null) {
            return 11; // B1
        }
        final CoreOrder m = orders.get(makerOms);
        if (m == null) {
            return 12;
        }
        if (t == m) {
            return 50; // B5
        }
        if (t.userId != takerUser) {
            return 21; // B2
        }
        if (m.userId != makerUser) {
            return 22;
        }
        if (t.marketId != marketId) {
            return 31; // B3
        }
        if (m.marketId != marketId) {
            return 32;
        }
        final int takerSide = takerIsBuy ? SIDE_BUY : SIDE_SELL;
        if (t.side != takerSide) {
            return 41; // B4
        }
        if (m.side != (takerIsBuy ? SIDE_SELL : SIDE_BUY)) {
            return 42;
        }
        final int tCase = legCase(t, takerLeg);
        if (tCase == 0) {
            return 61; // B6
        }
        final int mCase = legCase(m, makerLeg);
        if (mCase == 0) {
            return 62;
        }
        if (quantity > fillableOnLeg(t, tCase)) {
            return 71; // B7
        }
        if (quantity > fillableOnLeg(m, mCase)) {
            return 72;
        }
        if (!insideLimit(t, tCase, price)) {
            return 81; // B8
        }
        if (!insideLimit(m, mCase, price)) {
            return 82;
        }
        final MarketDef market = ledger.coreConfig().market(marketId); // known: admitSettle refused an unknown market
        final long quoteAmt = FixedPoint.multiply(price, quantity); // fits: admitSettle refused an overflowing notional
        if (!holdCovers(t, market, quoteAmt, quantity)) {
            return 91; // B9
        }
        if (!holdCovers(m, market, quoteAmt, quantity)) {
            return 92;
        }
        if (quoteAmt <= 0) {
            return 100; // B10
        }
        boundTaker = t;
        boundMaker = m;
        boundTakerCase = tCase;
        boundMakerCase = mCase;
        return 0;
    }

    /**
     * B6: the leg case of a trade on {@code legId} for {@code o}, or 0 when core does not accept that leg. Exactly the legs
     * the fill accepted without a fault before the binding existed: the current leg (old-leg trades inside a replace
     * window included), the implicit ack of a pending CREATE, and the new leg of a pending replace; the latter two only
     * when the monotonicity belt admits the leg.
     */
    private static int legCase(final CoreOrder o, final long legId) {
        if (legId <= 0) {
            return 0;
        }
        if (o.currentLegId == 0 && o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CREATE) {
            return beltRefuses(o, legId) ? 0 : LEG_IMPLICIT_ACK; // a refusal here was belt site 1
        }
        if (legId == o.currentLegId) {
            return LEG_CURRENT;
        }
        if (o.has(CoreOrder.F_REPLACE_PENDING) && o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_AMEND) {
            return beltRefuses(o, legId) ? 0 : LEG_NEW_IN_WINDOW; // a refusal here was belt site 2
        }
        return 0;
    }

    /**
     * B7: what a trade on the leg case {@code legCase} can still fill. The current leg and an implicit ack fill the order's
     * remaining quantity, an iceberg only its current slice. The new leg of a replace fills what the replace leaves:
     * {@code max(0, pendingQuantity - filledQty)}, the remaining quantity resolveReplace installs. That is never above the
     * leg the AMEND minted ({@code pendingLegQty = pendingQuantity - filledQty} at the mint, and filledQty only grows).
     */
    private static long fillableOnLeg(final CoreOrder o, final int legCase) {
        if (legCase == LEG_NEW_IN_WINDOW) {
            return Math.max(0L, o.pendingQuantity - o.filledQty);
        }
        return o.orderType == TYPE_ICEBERG ? Math.min(o.remainingQty, o.sliceRemainingQty) : o.remainingQty;
    }

    /**
     * B8: a buy never above its limit, a sell never below it; the limit of a replace's new leg is the pending price, the
     * limit of a price-less order (MARKET, STOP_LOSS, TRAILING_STOP) the worst price its MARKET create carried.
     */
    private static boolean insideLimit(final CoreOrder o, final int legCase, final long price) {
        final long limit = isPriceLess(o.orderType) ? o.protectionPrice : legCase == LEG_NEW_IN_WINDOW ? o.pendingPrice : o.price;
        return o.side == SIDE_BUY ? price <= limit : price >= limit;
    }

    /** B9: the order's hold is in the asset its side pays and still has the debit (buyer: the quote amount, seller: the quantity). */
    private boolean holdCovers(final CoreOrder o, final MarketDef market, final long quoteAmt, final long quantity) {
        final Account a = ledger.account(o.userId);
        if (a == null) {
            return false;
        }
        final boolean buy = o.side == SIDE_BUY;
        final int asset = buy ? market.quoteAssetId() : market.baseAssetId();
        return a.holdAssetId(o.orderId) == asset && a.holdRemaining(o.orderId) >= (buy ? quoteAmt : quantity);
    }

    /** The order accounting of a bound trade side ({@link #bind} judged every row; nothing here re-judges them). */
    private void applyFill(final CoreOrder o, final int legCase, final long legId, final long price, final long quantity,
                           final long tradeId, final long now) {
        boolean implicitAck = false;
        boolean windowClosedByTrade = false;
        if (legCase == LEG_IMPLICIT_ACK) {
            // implicit ack: the leg exists at the ME (contract 3.1); the post-ack rules run after the fill below
            o.unset(CoreOrder.F_ME_RELEASED); // review Q3: the ME judged this id above its floor
            deferUpTo(o, DispatchKind.CREATE.code()); // M1
            o.currentLegId = legId;
            clearPending(o);
            o.status = (byte) ST_NEW;
            o.updatedAtUs = now;
            implicitAckCount++;
            implicitAck = true;
            emitEvent(o, EventKind.ACK_NEW, CoreRejectReason.NONE, 0L, 0L, 0L, now);
        } else if (legCase == LEG_NEW_IN_WINDOW) {
            // a trade on the NEW leg before the amend outcome: resolve first (B7), then fill; the window is closed
            // by this trade, so the post-window rules (3.8 #9/#13: a cancel flagged meanwhile) run after the fill
            o.unset(CoreOrder.F_ME_RELEASED); // review Q3
            deferUpTo(o, DispatchKind.AMEND.code()); // M2
            clearPending(o);
            resolveReplace(o, legId, now, quantity);
            windowClosedByTrade = true;
        }
        final long fillQty = quantity; // B7: at most what the leg can still fill
        o.filledQty += fillQty;
        o.remainingQty -= fillQty;
        if (o.orderType == TYPE_ICEBERG) {
            o.sliceRemainingQty -= fillQty; // B7: within the current slice
        }
        addCumQuote(o, FixedPoint.multiply(price, fillQty), tradeId);
        o.lastPrice = price;
        o.lastQty = fillQty;
        o.updatedAtUs = now;
        final UserRisk u = userOrCreate(o.userId);
        u.release(o.marketId, o.side, fillQty);
        final long pos = u.position(o.marketId);
        final long projected = o.side == SIDE_BUY ? pos + fillQty : pos - fillQty;
        final boolean wrap = o.side == SIDE_BUY ? projected < pos : projected > pos;
        if (wrap || projected == Long.MIN_VALUE) {
            fault(OrderFaultKind.POSITION_OVERFLOW, o, tradeId, fillQty);
            u.setPosition(o.marketId, o.side == SIDE_BUY ? Long.MAX_VALUE : Long.MIN_VALUE + 1);
        } else {
            u.setPosition(o.marketId, projected);
        }
        if (o.remainingQty == 0) {
            terminalize(o, ST_FILLED, EventKind.FILL, CoreRejectReason.NONE, price, fillQty, tradeId, now);
            return;
        }
        if (o.status == ST_PENDING_NEW || o.status == ST_NEW) {
            o.status = (byte) ST_PARTIALLY_FILLED; // an open replace window keeps PENDING_REPLACE until it resolves
        }
        emitEvent(o, EventKind.FILL, CoreRejectReason.NONE, price, fillQty, tradeId, now);
        if (implicitAck) {
            afterAck(o, now);
        }
        if (windowClosedByTrade && orders.get(o.orderId) == o) {
            afterWindow(o, now);
        }
        if (o.orderType == TYPE_ICEBERG && o.sliceRemainingQty == 0 && orders.get(o.orderId) == o) {
            onSliceExhausted(o, now);
        }
    }

    /**
     * The current slice has nothing left. A cancel in flight ends the parent now (no live slice remains to cancel);
     * a quarantined parent waits, and so does one whose market is not working; otherwise the next slice is released in
     * this same apply. While {@link #endsWait} the cancel does not end it either: a lost part may have sent the next slice.
     */
    private void onSliceExhausted(final CoreOrder o, final long now) {
        if (o.hiddenQty <= 0 || o.isTerminal()) {
            return;
        }
        if (o.has(CoreOrder.F_CANCEL_PENDING)) {
            if (endsWait()) {
                hold(o);
            } else {
                endCancelled(o, now);
            }
            return;
        }
        if (o.has(CoreOrder.F_QUARANTINED) || o.has(CoreOrder.F_DISPATCH_PENDING)) {
            return;
        }
        o.oldLegId = o.currentLegId; // the used-up leg: what the ME still says about it is stale
        o.currentLegId = 0L;
        if (!working(o.marketId)) {
            o.updatedAtUs = now;
            waitingIcebergs.add(o.orderId);
            return;
        }
        refill(o, now);
    }

    /** End an order whose cancel or expiry was accepted and that has nothing at the ME. */
    private void endCancelled(final CoreOrder o, final long now) {
        final boolean expired = o.has(CoreOrder.F_EXPIRY_REQUESTED);
        terminalize(o, expired ? ST_EXPIRED : ST_CANCELLED, expired ? EventKind.EXPIRED : EventKind.CANCELLED,
                CoreRejectReason.NONE, 0L, 0L, 0L, now);
    }

    /**
     * While a start check is open, or this core is proven older, an order that waits in the core does not end: the lost part
     * may have sent its child or its next slice, and only the record can prove that when the match engine's entry arrives.
     * While the exchange is held or sealed it does not end either: its end would release a hold.
     */
    private boolean endsWait() {
        final OrderEntryGate gate = ledger.gate();
        return gate.has(OrderEntryGate.GLOBAL, GateReason.START_CHECK) || gate.has(OrderEntryGate.GLOBAL, GateReason.CORE_BEHIND)
                || !ledger.hold().open();
    }

    /**
     * Its cancel or expiry was accepted, it has nothing to trade at the ME, and it did not end because of
     * {@link #endsWait}: an armed order, or an iceberg with its slice used up. {@link #endHeld} ends it.
     */
    private static boolean isHeld(final CoreOrder o) {
        return o.has(CoreOrder.F_CANCEL_PENDING) && !holdsCancelBack(o) && (o.status == ST_PENDING_TRIGGER
                || (o.orderType == TYPE_ICEBERG && o.sliceRemainingQty == 0 && o.hiddenQty > 0));
    }

    /**
     * After an opening the held orders of a market are due at the next sweep: a quiet or halted market sends no tick. The
     * deadline is a constant, so a member restored before the sweep has the same one.
     */
    private void sweepHeld(final int marketId) {
        if (held[marketId] && !endsWait()) {
            ledger.deadlines().add(0L, marketId, DeadlineIndex.KIND_HELD);
        }
    }

    /** Keep {@code o} until the first tick or sweep after the opening: the trigger book or the waiting icebergs name it. */
    private void hold(final CoreOrder o) {
        if (o.has(CoreOrder.F_QUARANTINED)) {
            o.set(CoreOrder.F_EXIT_WAITING); // the accepted exit, which now waits for the opening
            if (o.status == ST_PENDING_TRIGGER) {
                triggers.add(o); // the quarantine took it out
            }
        }
        if (o.status != ST_PENDING_TRIGGER) {
            waitingIcebergs.add(o.orderId);
        }
        held[o.marketId] = true;
    }

    /** The first tick of a market or the first sweep after the opening: the orders whose end waited end now, ascending. */
    private void endHeld(final int marketId, final long now) {
        held[marketId] = false;
        ledger.deadlines().remove(0L, marketId, DeadlineIndex.KIND_HELD);
        final org.agrona.collections.LongArrayList waiting = heldScratch;
        waiting.clear();
        triggers.collectAll(marketId, waiting);
        for (final Long id : waitingIcebergs) {
            waiting.addLong(id);
        }
        int n = 0;
        final long[] ids = idScratch(waiting.size());
        for (int i = 0; i < waiting.size(); i++) {
            final CoreOrder o = orders.get(waiting.getLong(i));
            if (o.marketId == marketId && isHeld(o)) {
                ids[n++] = o.orderId;
            }
        }
        Arrays.sort(ids, 0, n);
        for (int i = 0; i < n; i++) {
            endCancelled(orders.get(ids[i]), now);
        }
    }

    /** Work the next slice of an iceberg with nothing at the ME. */
    private void refill(final CoreOrder o, final long now) {
        final long next = Math.min(o.displayQty, o.hiddenQty);
        o.hiddenQty -= next;
        o.sliceRemainingQty = next;
        nextCommand(o, CoreOrder.PK_CREATE);
        o.updatedAtUs = now;
        sliceCount++;
        dispatch(ledger.eventSink(), o);
        emitEvent(o, EventKind.SLICE_SUBMITTED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
    }

    /** What a create ACK triggers once the leg is known: the cancel asked for meanwhile (C8b). */
    private void afterAck(final CoreOrder o, final long now) {
        if (holdsCancelBack(o) || o.has(CoreOrder.F_DISPATCH_PENDING)) {
            return;
        }
        if (o.has(CoreOrder.F_IOC) || o.has(CoreOrder.F_FOK) || meOrderType(o) == TYPE_MARKET) {
            return; // The ME ends such an order inside its create; a cancel would only meet UNKNOWN_LEG
        }
        if (o.has(CoreOrder.F_CANCEL_PENDING)) {
            mintCancel(o, now);
        }
    }

    /** A replace window closed (resolved or aborted) with the order still live: a cancel asked for meanwhile goes out now. */
    private void afterWindow(final CoreOrder o, final long now) {
        if (o.remainingQty == 0) {
            terminalize(o, ST_FILLED, EventKind.FILL, CoreRejectReason.NONE, o.lastPrice, 0L, 0L, now); // fills inside the window reached the new quantity
            return;
        }
        if (o.has(CoreOrder.F_CANCEL_PENDING) && !holdsCancelBack(o) && !o.has(CoreOrder.F_DISPATCH_PENDING)) {
            mintCancel(o, now);
        }
    }

    /** A quarantine sends no cancel, except the one an accepted exit waits to send. */
    private static boolean holdsCancelBack(final CoreOrder o) {
        return o.has(CoreOrder.F_QUARANTINED) && !o.has(CoreOrder.F_EXIT_WAITING);
    }

    /**
     * MeJournalTerminal (63) with the ME reject code: the code reaches the terminal event this entry makes (D9b). The
     * signature below is this with no code.
     */
    public void applyTerminal(final long egressSeq, final long legId, final long userId, final int marketId, final int statusCode,
                              final long meTimestamp, final long omsOrderId, final long meEpoch, final long timestamp,
                              final int meReason) {
        pendingMeReason = meReason;
        try {
            applyTerminal(egressSeq, legId, userId, marketId, statusCode, meTimestamp, omsOrderId, meEpoch, timestamp);
        } finally {
            pendingMeReason = NOT_ME_SOURCED;
        }
    }

    /**
     * MeCommandOutcome (64) with {@code oldCancelled} (D9a): every caller reaches the tables, the 64 tail takes the
     * section 2 defaults.
     */
    public void applyOutcome(final long egressSeq, final long commandIdHigh, final long commandIdLow, final long userId,
                             final long omsOrderId, final long oldOrderId, final long price, final long quantity, final long budget,
                             final int marketId, final int commandKind, final int result, final long legId, final int reason,
                             final long meTimestamp, final long meEpoch, final long timestamp, final boolean oldCancelled) {
        applyOutcomeV3(outcomeWithDefaults(defaultOutcome, egressSeq, 0L, commandIdHigh, commandIdLow, userId, omsOrderId,
                oldOrderId, price, quantity, budget, marketId, commandKind, result, legId, reason, oldCancelled, meTimestamp,
                meEpoch), timestamp);
    }

    private long immediateWithoutLimitCount;

    /** Creates minted here that trade now or not at all and carry no time limit: fired stops. No replicated state. */
    public long immediateWithoutLimitCount() {
        return immediateWithoutLimitCount;
    }

    private final MatchClock matchClock = new MatchClock();

    /** What this member saw of the match engine's clock; no replicated state. */
    public MatchClock matchClock() {
        return matchClock;
    }

    public long legRegressionCount() { return legRegressionCount; }
    public long oldCancelledIgnoredCount() { return oldCancelledIgnoredCount; }

    /** MeJournalTerminal (63). Contract §3.2. */
    public void applyTerminal(final long egressSeq, final long legId, final long userId, final int marketId, final int statusCode,
                              final long meTimestamp, final long omsOrderId, final long meEpoch, final long timestamp) {
        terminalBody(legId, statusCode, omsOrderId, meTimestamp, timestamp);
        endApply();
    }

    private void terminalBody(final long legId, final int statusCode, final long omsOrderId, final long meTimestamp,
                              final long timestamp) {
        ledger.observeLogTime(timestamp);
        final long now = ledger.getLastLogTime();
        final CoreOrder o = orders.get(omsOrderId);
        if (o == null) {
            staleTerminalCount++;
            return;
        }
        if (legId <= 0) {
            // A terminal naming leg 0 changes nothing (the R1 hole: it would terminalize a pending CREATE)
            legZeroRefusedCount++;
            staleTerminalCount++;
            return;
        }
        if (o.has(CoreOrder.F_REPLACE_PENDING) && legId != 0 && legId != o.currentLegId) {
            if (beltRefuses(o, legId)) {
                legRegressionCount++; // Site 3: an older leg never resolves the replace
                staleTerminalCount++;
                return;
            }
            // the NEW leg speaks before the amend outcome: resolve first, then apply (B7)
            if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_AMEND) {
                o.unset(CoreOrder.F_ME_RELEASED); // review Q3
                deferUpTo(o, DispatchKind.AMEND.code()); // M3
            }
            clearPending(o);
            resolveReplace(o, legId, now, 0L);
        }
        if (!o.has(CoreOrder.F_REPLACE_PENDING) && legId != 0 && o.currentLegId == 0 && legId != o.oldLegId
                && o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CREATE) {
            if (beltRefuses(o, legId)) {
                legRegressionCount++; // Site 4 (G9, H1): no leg learned, no slice minted
                staleTerminalCount++;
                return;
            }
            // G9: the ME journals a terminal for a create it refused or ended before its outcome reached us.
            // Learn the leg and apply the terminal; the later CREATE outcome is redundant. A refused leg never rested,
            // so no ACK_NEW is announced for it.
            matchClock.answered(o, meTimestamp, now);
            o.unset(CoreOrder.F_ME_RELEASED); // review Q3
            deferUpTo(o, DispatchKind.CREATE.code()); // M4
            o.currentLegId = legId;
            clearPending(o);
            implicitAckCount++;
            // An IOC/FOK leg the ME killed (CANCELLED) never rested: no ACK_NEW
            if (statusCode != ST_REJECTED && !(statusCode == ST_CANCELLED && iocOrFok(o))) {
                if (o.status == ST_PENDING_NEW) {
                    o.status = (byte) ST_NEW;
                }
                emitEvent(o, EventKind.ACK_NEW, CoreRejectReason.NONE, 0L, 0L, 0L, now);
            }
        }
        if (legId != o.currentLegId) {
            staleTerminalCount++; // includes the previous iceberg slice (legId == oldLegId)
            return;
        }
        if (o.has(CoreOrder.F_REPLACE_PENDING)) {
            if (statusCode == ST_REJECTED) {
                if (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_AMEND) {
                    o.unset(CoreOrder.F_ME_RELEASED); // review Q3
                    deferUpTo(o, DispatchKind.AMEND.code()); // M5
                }
                clearPending(o); // the ME named the OLD leg when it refused the amend (A6): abort, order stays live
                abortReplace(o, CoreRejectReason.ME_REJECTED, now);
                afterWindow(o, now);
            } else {
                staleTerminalCount++; // the replace's own cancel of the old leg: bookkeeping only
            }
            return;
        }
        switch (statusCode) {
            case ST_FILLED:
                if (o.orderType == TYPE_ICEBERG && o.hiddenQty > 0) {
                    // the current slice ended at the ME while the parent has more to work
                    if (o.sliceRemainingQty > 0) {
                        fault(OrderFaultKind.SETTLE, o, 0L, o.sliceRemainingQty);
                        o.hiddenQty += o.sliceRemainingQty; // the unfilled part goes back to hidden: remaining == slice + hidden
                        o.sliceRemainingQty = 0L;
                    }
                    onSliceExhausted(o, now);
                    break;
                }
                if (o.remainingQty > 0) {
                    fault(OrderFaultKind.SETTLE, o, 0L, o.remainingQty);
                }
                terminalize(o, ST_FILLED, EventKind.FILL, CoreRejectReason.NONE, o.lastPrice, 0L, 0L, now);
                break;
            case ST_CANCELLED:
                if (o.has(CoreOrder.F_EXPIRY_REQUESTED) || iocOrFok(o)) {
                    // An IOC/FOK leg the ME cancelled (reasons 12, 13, 14, 7 in meReason) ends EXPIRED
                    terminalize(o, ST_EXPIRED, EventKind.EXPIRED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
                } else {
                    terminalize(o, ST_CANCELLED, EventKind.CANCELLED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
                }
                break;
            case ST_REJECTED:
                if (pendingMeReason == ME_TOO_LATE) {
                    matchClock.tooLate(o, meTimestamp, now);
                }
                terminalize(o, ST_REJECTED, EventKind.REJECTED, CoreRejectReason.ME_REJECTED, 0L, 0L, 0L, now);
                break;
            case ST_EXPIRED:
                terminalize(o, ST_EXPIRED, EventKind.EXPIRED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
                break;
            default:
                staleTerminalCount++;
                break;
        }
    }

    /** MeCommandOutcome (64). Contract §3.3. */
    public void applyOutcome(final long egressSeq, final long commandIdHigh, final long commandIdLow, final long userId,
                             final long omsOrderId, final long oldOrderId, final long price, final long quantity, final long budget,
                             final int marketId, final int commandKind, final int result, final long legId, final int reason,
                             final long meTimestamp, final long meEpoch, final long timestamp) {
        applyOutcome(egressSeq, commandIdHigh, commandIdLow, userId, omsOrderId, oldOrderId, price, quantity, budget, marketId,
                commandKind, result, legId, reason, meTimestamp, meEpoch, timestamp, false);
    }

    // ================================================================ releases, Tables A-D, the 67, capacity

    private static boolean iocOrFok(final CoreOrder o) {
        return o.has(CoreOrder.F_IOC) || o.has(CoreOrder.F_FOK);
    }

    /** Record the UP_TO of a resolution site (floor captured now, before clearPending); flushed by endApply. */
    private void deferUpTo(final CoreOrder o, final int kindCode) {
        if (deferredCount == DEFERRED_LIMIT) {
            throw new IllegalStateException("release rule: a fifth deferred UP_TO in one apply (order " + o.orderId + ")");
        }
        deferredOrder[deferredCount] = o.orderId;
        deferredFloor[deferredCount] = ((long) o.attempt << 2) | kindCode;
        deferredCount++;
    }

    /**
     * The end of every mutating public apply: the deferred UP_TO releases (recording order; only for
     * an order still live and without {@code F_ME_RELEASED}), then the capacity rule of 3.5; on every behaviour the
     * maintained gauges of the index (1.6). A refused apply recorded nothing, so it flushes nothing.
     */
    private void endApply() {
        if (deferredCount > 0) {
            final int n = deferredCount;
            deferredCount = 0;
            for (int i = 0; i < n; i++) {
                final CoreOrder o = orders.get(deferredOrder[i]);
                if (o != null && !o.has(CoreOrder.F_ME_RELEASED)) {
                    mintRelease(deferredOrder[i], deferredFloor[i], ReleaseBacklog.SCOPE_UP_TO, null);
                }
            }
        }
        capacityRule();
        refreshGauges();
    }

    private void refreshGauges() {
        final long trading = index.headSeq(PendingDispatchIndex.TAG_TRADING);
        final long orphan = index.headSeq(PendingDispatchIndex.TAG_ORPHAN);
        pendingOldestSeq = trading == 0 ? orphan : orphan == 0 ? trading : Math.min(trading, orphan);
        oldestReleaseSeq = index.headSeq(PendingDispatchIndex.TAG_RELEASE);
    }

    /**
     * One release mint. It advances the replicated dispatchSeq, indexes the seq (tag RELEASE), writes the backlog
     * entry (supersede: the old seq leaves the index; ORDER replaces UP_TO, an UP_TO never replaces ORDER) and emits the
     * frozen RELEASE_ID mapping. It touches no CoreOrder ({@code dying} is only read, for the M11 identity).
     */
    private long mintRelease(final long h, final long floor, final int scope, final CoreOrder dying) {
        ReleaseBacklog.Entry b = backlog.get(h);
        if (b != null) {
            if (b.scope == ReleaseBacklog.SCOPE_ORDER && scope == ReleaseBacklog.SCOPE_UP_TO) {
                releaseSkippedCount++; // unreachable (UP_TO flushes only for a live order, ORDER exists only for a dead one)
                return 0L;
            }
            if (b.stage != ReleaseBacklog.STAGE_PARKED) {
                index.remove(b.dispatchSeq);
            }
            if (b.stage != ReleaseBacklog.STAGE_RELEASE) {
                backlog.setStage(b, ReleaseBacklog.STAGE_RELEASE);
            } else {
                releaseSupersededCount++;
            }
        } else {
            b = backlog.insert(h);
        }
        final long seq = ledger.getDispatchSeq() + 1;
        ledger.setDispatchSeq(seq);
        index.add(seq, h, PendingDispatchIndex.TAG_RELEASE);
        b.floor = floor;
        b.dispatchSeq = seq;
        b.mintBehaviour = mintBehaviour();
        backlog.setScope(b, scope);
        if (dying != null) {
            b.userId = dying.userId;
            b.marketId = dying.marketId;
            b.side = dying.side;
            b.meOrderType = meOrderType(dying);
            b.legId = dying.currentLegId != 0 ? dying.currentLegId : dying.oldLegId;
            b.attempt = dying.attempt;
            b.orphanTries = 0;
        }
        if (scope == ReleaseBacklog.SCOPE_ORDER) {
            releaseMintedOrderCount++;
        } else {
            releaseMintedUpToCount++;
        }
        rules.apply(b.mintBehaviour).release(ledger.eventSink(), false, b);
        return seq;
    }

    /** The orphan cancel of {@code b.legId} for {@code b.attempt}; its seq replaces the release in the index. */
    private long mintOrphanCancel(final ReleaseBacklog.Entry b) {
        index.remove(b.dispatchSeq);
        final long seq = ledger.getDispatchSeq() + 1;
        ledger.setDispatchSeq(seq);
        index.add(seq, b.orderId, PendingDispatchIndex.TAG_ORPHAN);
        b.dispatchSeq = seq;
        b.mintBehaviour = mintBehaviour();
        orphanCancelCount++;
        rules.apply(b.mintBehaviour).orphanCancel(ledger.eventSink(), false, b);
        return seq;
    }

    /** Set F_ME_RELEASED and abandon the order's backlog entry in the same apply. */
    private void markReleased(final CoreOrder o) {
        o.set(CoreOrder.F_ME_RELEASED);
        final ReleaseBacklog.Entry b = backlog.get(o.orderId);
        if (b != null) {
            if (b.stage != ReleaseBacklog.STAGE_PARKED) {
                index.remove(b.dispatchSeq);
            }
            final long floor = b.floor;
            final int scope = b.scope;
            backlog.remove(o.orderId);
            releaseAbandonedCount++;
            ledger.eventSink().onReleaseEffect(o.orderId, floor, scopeOf(scope), null, ROW_ABANDON);
        }
    }

    private void clearOrphanWait(final long h) {
        if (orphanCapacityWait.remove(h)) {
            capacityParked--;
        }
    }

    // ---------------------------------------------------------------- an exchange that only cancels

    private boolean cancelsOnly() {
        return globalHas(GateReason.CANCELS_ONLY);
    }

    /** The commandIdLow of the pending create or amend, or -1: a command that can lead to a trade. */
    private static long pendingEntryId(final CoreOrder o) {
        return o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind != CoreOrder.PK_CANCEL
                ? ((long) o.attempt << 2) | kindCodeOf(o.pendingKind) : -1L;
    }

    /** Was the match engine told to forget the pending create or amend? A later command has a higher id than any other floor. */
    private boolean forgetting(final CoreOrder o) {
        final long id = pendingEntryId(o);
        if (id < 0 || !o.has(CoreOrder.F_CANCEL_PENDING)) {
            return false;
        }
        final ReleaseBacklog.Entry b = backlog.get(o.orderId);
        return b != null && b.scope == ReleaseBacklog.SCOPE_UP_TO && b.floor >= id;
    }

    /** An order with a broken link keeps today's path: its floor at the match engine is unknown, a release may stay unanswered. */
    private static boolean brokenLink(final CoreOrder o) {
        return o.has(CoreOrder.F_QUARANTINED) || o.has(CoreOrder.F_ME_RELEASED);
    }

    /**
     * The cancel or expiry of an order whose create or amend has no answer, while the exchange only cancels or in
     * the entry of a lift: the match engine is told to forget that command. This core cannot know whether it was ever sent.
     * The confirmation decides ({@link #endForgotten}): the journal of the match engine has everything the command did
     * before it.
     */
    private void forgetCommand(final CoreOrder o) {
        final long id = pendingEntryId(o);
        if (id >= 0 && !brokenLink(o) && !forgetting(o)) {
            mintRelease(o.orderId, id, ReleaseBacklog.SCOPE_UP_TO, null);
        }
    }

    /**
     * The cancels and expiries accepted until now, in the order of their commands: the gate has just got CANCELS_ONLY, or a
     * hold was lifted and a command from before it may be given long after its time.
     */
    public void forgetCancelledCommands() {
        int n = 0;
        long[] ids = new long[64];
        for (int slot = index.firstSlotAfter(0L); slot < index.end(); slot = index.nextSlot(slot)) {
            if (index.isDead(slot) || index.tagAt(slot) != PendingDispatchIndex.TAG_TRADING
                    || !orders.get(index.refAt(slot)).has(CoreOrder.F_CANCEL_PENDING)) {
                continue;
            }
            if (n == ids.length) {
                ids = Arrays.copyOf(ids, n * 2);
            }
            ids[n++] = index.refAt(slot); // a release goes into the same index: collected first
        }
        for (int i = 0; i < n; i++) {
            forgetCommand(orders.get(ids[i]));
        }
        endApply();
    }

    /**
     * The match engine confirmed that it forgot the command of {@code o}, and the command has no answer: it was never
     * executed and never will be. A create ends the order, an amend ends as a refused one and its cancel goes out.
     */
    private void endForgotten(final CoreOrder o, final long now) {
        final boolean create = o.pendingKind == CoreOrder.PK_CREATE;
        clearPending(o);
        if (create) {
            endCancelled(o, now);
        } else {
            abortReplace(o, CoreRejectReason.ME_RELEASED, now);
            afterWindow(o, now);
        }
    }

    /**
     * The first order of {@code v} whose pending create or amend the match engine was told to forget by a release this core
     * did not send, or 0. Only a lost part of this core's log can have sent it, together with the cancel it stood for.
     */
    public long releaseOfNoCommand(final MeReleaseView v) {
        for (int i = 0; i < v.count; i++) {
            if (v.result[i] == RESULT_LEG_LIVE_RELEASE) {
                continue;
            }
            final CoreOrder o = orders.get(v.commandIdHigh[i]);
            final long id = o == null || brokenLink(o) ? -1L : pendingEntryId(o);
            if (id >= 0 && (v.scope[i] == ReleaseBacklog.SCOPE_ORDER || v.idLowFloor[i] >= id) && !forgetting(o)) {
                return o.orderId;
            }
        }
        return 0L;
    }

    /** Drop {@code b} (a dominating confirmation, C1/C2). */
    private void dropEntry(final ReleaseBacklog.Entry b) {
        clearOrphanWait(b.orderId);
        if (b.stage != ReleaseBacklog.STAGE_PARKED) {
            index.remove(b.dispatchSeq);
        }
        backlog.remove(b.orderId);
    }

    private void park(final ReleaseBacklog.Entry b) {
        index.remove(b.dispatchSeq);
        backlog.setStage(b, ReleaseBacklog.STAGE_PARKED);
        parkedCount++;
    }

    private boolean globalHas(final GateReason r) {
        return (ledger.gate().reasons(OrderEntryGate.GLOBAL) & (1 << r.code())) != 0;
    }

    /** Releases on their way to the match engine without a confirmation; a parked one is not, its leg still rests there. */
    public int pendingReleases() {
        return index.live(PendingDispatchIndex.TAG_RELEASE);
    }

    /** The pending command count {@code P} (index entries of the trading and orphan tags). */
    public long pendingCommands() {
        return index.live(PendingDispatchIndex.TAG_TRADING) + index.live(PendingDispatchIndex.TAG_ORPHAN);
    }

    /** Schmitt trigger, integer only; unbound or {@code C == 0} never gates (W6). */
    private void capacityRule() {
        final long c = ledger.feed().meLedgerCapacity();
        if (ledger.feed().boundMeEpoch() == 0 || c < 1) {
            return;
        }
        final long e = meLedgerSize + pendingCommands();
        if (!capacityHigh && com.openexchange.core.application.engine.config.MatchTable.high(e, c)) {
            capacityHigh = true;
            ledger.suspendGateInternally(OrderEntryGate.GLOBAL, GateReason.ME_CAPACITY);
        } else if (capacityHigh && 5 * e <= 3 * c) {
            capacityHigh = false;
            ledger.clearGateInternally(OrderEntryGate.GLOBAL, GateReason.ME_CAPACITY);
        }
    }

    /** CAPACITY outcome rule (Tables A-C row 3, E4); {@code L = C} was already set by step 0. */
    private void capacityOutcome(final long orderId, final long userId, final int marketId) {
        capacityOutcomeCount++;
        if (!globalHas(GateReason.ME_CAPACITY)) {
            capacityWhileOpenCount++;
            fault(OrderFaultKind.ME_CAPACITY_WHILE_OPEN, orderId, userId, marketId, 0L, meLedgerSize + pendingCommands());
        }
        ledger.suspendGateInternally(OrderEntryGate.GLOBAL, GateReason.ME_CAPACITY);
        capacityHigh = true;
    }

    /** Step 0 of 3.3 and the root of 3.2: decided at apply, never left to the restore. */
    private void linkCheck(final long ledgerSize, final long ledgerCapacity, final boolean behaviourMismatch,
                           final boolean capacityResult) {
        final long c = ledger.feed().meLedgerCapacity();
        final boolean clamped = ledgerSize > c;
        // ledgerSize < 0 cannot pass the 3.9 decode; an engine-API caller that sends one is clamped to 0 and named (P1)
        final boolean mismatch = ledgerCapacity != c || behaviourMismatch || clamped || ledgerSize < 0
                || (capacityResult && ledgerSize != ledgerCapacity);
        meLedgerSize = capacityResult ? c : Math.max(0L, Math.min(ledgerSize, c));
        if (mismatch) {
            meLinkMismatchCount++;
            if (clamped) {
                meLedgerSizeClampedCount++;
            }
            ledger.suspendGateInternally(OrderEntryGate.GLOBAL, GateReason.ME_BEHAVIOR);
        }
    }

    private void gateMarket(final int marketId) {
        ledger.suspendGateInternally(marketId, GateReason.ME_LEG_LIVE);
    }

    private void setCapacityWait(final CoreOrder o) {
        if (!o.has(CoreOrder.F_ME_CAPACITY_WAIT)) {
            o.set(CoreOrder.F_ME_CAPACITY_WAIT);
            capacityParked++;
        }
    }

    private void quarantine(final CoreOrder o, final long now) {
        clearPending(o);
        if (!o.has(CoreOrder.F_QUARANTINED)) {
            quarantinedLive++;
        }
        o.set(CoreOrder.F_QUARANTINED);
        waitingIcebergs.remove(o.orderId);
        o.unset(CoreOrder.F_EXIT_WAITING); // the command an exit waited for is gone: the next exit is judged afresh
        o.unset(CoreOrder.F_EXIT_ASKED);
        o.rejectReason = (byte) CoreRejectReason.ME_CONFLICT.code();
        o.updatedAtUs = now;
        conflictCount++;
        emitEvent(o, EventKind.QUARANTINED, CoreRejectReason.ME_CONFLICT, 0L, 0L, 0L, now);
    }

    /**
     * MeCommandOutcome 64: step 0 (link check and clamp), the outcome match, the monotonicity belt, then Tables
     * A (pending CREATE), B (pending CANCEL), C (pending AMEND) or D (unmatched). The engine guard for every caller.
     */
    public void applyOutcomeV3(final MeOutcomeView v, final long timestamp) {
        ledger.observeLogTime(timestamp);
        // For result 1, and the rows 7 and 8 (RELEASED and INVALID carry the 64's reason, 0 on the wire)
        pendingMeReason = (v.result == RESULT_REJECTED || v.result == RESULT_RELEASED || v.result == RESULT_INVALID)
                && v.reason >= 0 && v.reason <= 254 ? v.reason : NOT_ME_SOURCED;
        try {
            outcomeV3(v, ledger.getLastLogTime());
        } finally {
            pendingMeReason = NOT_ME_SOURCED;
            skipOrderRelease = false;
        }
        endApply();
    }

    /**
     * The outcome answers a command of a known order that this core has not sent: its attempt is above the last one, or it is
     * the last one with another kind (a command of this core took the number of one it lost).
     */
    public boolean aheadOfUs(final MeOutcomeView v) {
        final CoreOrder o = orders.get(v.commandIdHigh);
        if (o == null) {
            return false;
        }
        final long attempt = v.commandIdLow >> 2;
        return attempt > o.attempt || (attempt == o.attempt
                && (o.lastKind == CoreOrder.PK_NONE || (v.commandIdLow & 3) != kindCodeOf(o.lastKind)));
    }

    /**
     * A trade names a leg of a known order that no command of this core can have made: newer than every leg the order has
     * had, with no CREATE or AMEND in flight. A pending CREATE or AMEND ends only with its leg learned, with an answer that
     * says there is none, or with a broken link; so the match engine executed a command this core does not know. An order
     * whose link is broken (quarantined, or a command of it came back RELEASED) may have a leg the core was never told:
     * it proves nothing.
     */
    public boolean legOfNoCommand(final long orderId, final long legId) {
        final CoreOrder o = orders.get(orderId);
        return o != null && !beltRefuses(o, legId)
                && !(o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind != CoreOrder.PK_CANCEL)
                && !o.has(CoreOrder.F_QUARANTINED) && !o.has(CoreOrder.F_ME_RELEASED);
    }

    private void outcomeV3(final MeOutcomeView v, final long now) {
        linkCheck(v.ledgerSize, v.ledgerCapacity, v.behaviorVersion != ledger.feed().meBehaviorVersion(),
                v.result == RESULT_CAPACITY);
        final long h = v.commandIdHigh;
        final CoreOrder o = orders.get(h);
        if (o == null || !o.has(CoreOrder.F_DISPATCH_PENDING)
                || v.commandIdLow != (((long) o.attempt << 2) | kindCodeOf(o.pendingKind))) {
            unmatchedV3(v, o, now);
            return;
        }
        final int pending = o.pendingKind;
        final long legId = v.orderId;
        if (v.oldCancelled && pending != CoreOrder.PK_AMEND) {
            oldCancelledIgnoredCount++; // D9a: only an AMEND can cancel an old leg
        }
        if (v.result == RESULT_APPLIED && pending != CoreOrder.PK_CANCEL && beltRefuses(o, legId)) {
            // Sites 5 and 6 (legId <= 0 included: max(cur, old) >= 0): the pending command is left as it is
            legRegressionCount++;
            staleOutcomeCount++;
            return;
        }
        if (v.result <= RESULT_UNKNOWN_MARKET) {
            o.unset(CoreOrder.F_ME_RELEASED); // 3.1 rule 2: the ME judged this id above its coverage
        }
        switch (pending) {
            case CoreOrder.PK_CREATE: matchClock.answered(o, v.meTimestamp, now); outcomeCreate(o, v, legId, now); break;
            case CoreOrder.PK_CANCEL: outcomeCancel(o, v, now); break;
            default: outcomeAmend(o, v, legId, now); break;
        }
    }

    /** Table A, pending CREATE. */
    private void outcomeCreate(final CoreOrder o, final MeOutcomeView v, final long legId, final long now) {
        switch (v.result) {
            case RESULT_APPLIED:
                deferUpTo(o, DispatchKind.CREATE.code()); // M6
                o.currentLegId = legId;
                clearPending(o);
                if (o.status == ST_PENDING_NEW) {
                    o.status = (byte) ST_NEW;
                }
                o.updatedAtUs = now;
                emitEvent(o, EventKind.ACK_NEW, CoreRejectReason.NONE, 0L, 0L, 0L, now);
                afterAck(o, now);
                break;
            case RESULT_REJECTED:
            case RESULT_UNKNOWN_LEG:
            case RESULT_NOT_OWNER:
            case RESULT_UNKNOWN_MARKET:
                if (v.result == RESULT_REJECTED && v.reason == ME_TOO_LATE) {
                    matchClock.tooLate(o, v.meTimestamp, now);
                }
                clearPending(o);
                terminalize(o, ST_REJECTED, EventKind.REJECTED, meWhy(v.result), 0L, 0L, 0L, now); // M11
                break;
            case RESULT_CONFLICT:
                quarantine(o, now);
                break;
            case RESULT_CAPACITY:
                setCapacityWait(o);
                capacityOutcome(o.orderId, o.userId, o.marketId);
                break;
            case RESULT_RELEASED:
                // No leg exists (the dense cursor would have resolved an applied original first); no ORDER (rule 2)
                meReleaseEarlyCount++;
                fault(OrderFaultKind.ME_RELEASE_EARLY, o, 0L, v.commandIdLow);
                markReleased(o);
                clearPending(o);
                skipOrderRelease = true; // Table A row 7: the 64 that set the flag kills the order
                terminalize(o, ST_REJECTED, EventKind.REJECTED, CoreRejectReason.ME_RELEASED, 0L, 0L, 0L, now);
                break;
            default: // RESULT_INVALID (W8)
                meInvalidCount++;
                fault(OrderFaultKind.ME_INVALID, o, 0L, v.commandIdLow);
                clearPending(o);
                skipOrderRelease = o.has(CoreOrder.F_ME_RELEASED); // Table A row 8 on a flagged order: the 64 kept the flag
                terminalize(o, ST_REJECTED, EventKind.REJECTED, CoreRejectReason.ME_INVALID, 0L, 0L, 0L, now); // M11
                break;
        }
    }

    /** Table B, pending CANCEL. */
    private void outcomeCancel(final CoreOrder o, final MeOutcomeView v, final long now) {
        switch (v.result) {
            case RESULT_APPLIED:
                clearPending(o);
                if (o.has(CoreOrder.F_EXPIRY_REQUESTED)) {
                    terminalize(o, ST_EXPIRED, EventKind.EXPIRED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
                } else {
                    terminalize(o, ST_CANCELLED, EventKind.CANCELLED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
                }
                break;
            case RESULT_UNKNOWN_LEG:
                cancelRefusedCount++;
                if (endsWithoutLeg(o)) {
                    clearPending(o);
                    final boolean expired = o.has(CoreOrder.F_EXPIRY_REQUESTED);
                    terminalize(o, expired ? ST_EXPIRED : ST_CANCELLED, expired ? EventKind.EXPIRED : EventKind.CANCELLED,
                            CoreRejectReason.ME_UNKNOWN_LEG, 0L, 0L, 0L, now);
                    break;
                }
                cancelRefused(o);
                break;
            case RESULT_REJECTED:
            case RESULT_NOT_OWNER:
            case RESULT_UNKNOWN_MARKET:
                cancelRefusedCount++;
                cancelRefused(o);
                break;
            case RESULT_CONFLICT:
                quarantine(o, now);
                break;
            case RESULT_CAPACITY:
                setCapacityWait(o);
                capacityOutcome(o.orderId, o.userId, o.marketId);
                break;
            case RESULT_RELEASED:
                meReleaseEarlyCount++;
                fault(OrderFaultKind.ME_RELEASE_EARLY, o, 0L, v.commandIdLow);
                markReleased(o);
                clearPending(o); // the cancel flag stays, the order stays live on its resting leg; no automatic re-mint
                o.unset(CoreOrder.F_EXIT_ASKED);
                gateMarket(o.marketId);
                break;
            default: // RESULT_INVALID
                meInvalidCount++;
                fault(OrderFaultKind.ME_INVALID, o, 0L, v.commandIdLow);
                deferUpTo(o, DispatchKind.CANCEL.code()); // M10
                clearPending(o);
                o.unset(CoreOrder.F_EXIT_ASKED);
                gateMarket(o.marketId);
                break;
        }
    }

    /** The match engine refused the cancel: the order stays live, with its hold and with F_CANCEL_PENDING. */
    private void cancelRefused(final CoreOrder o) {
        deferUpTo(o, DispatchKind.CANCEL.code()); // M8
        clearPending(o);
        o.unset(CoreOrder.F_EXIT_ASKED);
    }

    /** Codes of the SETTLE fault of {@link #endsWithoutLeg}: what was missing. */
    public static final int NO_EXIT_ASKED = 1, WITHDRAWALS_NOT_BLOCKED = 2, NEW_ORDERS_NOT_BLOCKED = 4;

    /**
     * The match engine does not have the leg of {@code o}: may the order end, which releases the rest of its hold?
     *
     * <p>It never says so of an order that rests there. It removes a leg only together with the leg's terminal entry, or with
     * the outcome of the amend that replaced it, and both stand before this answer in its journal, which this core reads
     * without gaps: the order has ended, or has its new leg, before the answer comes. A restored match engine refuses an image
     * whose books and leg index differ, an older one closes the gate, markets are never removed, and a command that is
     * delivered again gets its first result. What is left is a terminal entry an operator skipped (FeedLatchClear).
     *
     * <p>That entry, or one skipped before it, may have been a fill, and then a part of the hold is owed. The core cannot tell.
     * So the order ends only when an operator's exit asked for this cancel and the account is locked against withdrawals and
     * new orders at this moment: the money is released inside the lock, and the operator books the difference before the
     * unlock. Otherwise a quarantined order stays as it is, with a fault that says what is missing. An order that is not
     * quarantined is left as after every other refusal.</p>
     */
    private boolean endsWithoutLeg(final CoreOrder o) {
        if (!o.has(CoreOrder.F_QUARANTINED)) {
            return false;
        }
        final Account account = ledger.account(o.userId);
        final int missing = (o.has(CoreOrder.F_EXIT_ASKED) ? 0 : NO_EXIT_ASKED)
                | (account.withdrawalsBlocked() ? 0 : WITHDRAWALS_NOT_BLOCKED)
                | (account.newOrdersBlocked() ? 0 : NEW_ORDERS_NOT_BLOCKED);
        ledger.logOrderWithoutLeg(o.orderId, o.userId, o.currentLegId, o.holdAssetId, account.holdRemaining(o.orderId), missing);
        if (missing != 0) {
            fault(OrderFaultKind.SETTLE, o, 0L, missing);
        }
        return missing == 0;
    }

    /** Table C, pending AMEND. */
    private void outcomeAmend(final CoreOrder o, final MeOutcomeView v, final long legId, final long now) {
        switch (v.result) {
            case RESULT_APPLIED:
                deferUpTo(o, DispatchKind.AMEND.code()); // M7 (M11 instead if afterWindow terminalizes)
                clearPending(o);
                resolveReplace(o, legId, now, 0L);
                afterWindow(o, now);
                break;
            case RESULT_REJECTED:
                if (v.oldCancelled) {
                    // The ME cancelled the old leg and placed nothing; terminalize releases the whole residual
                    clearPending(o);
                    terminalize(o, ST_REJECTED, EventKind.REJECTED, CoreRejectReason.ME_REJECTED, 0L, 0L, 0L, now); // M11
                    break;
                }
                if (v.reason == 16) {
                    // The fault first, it reads the reference closeReplaceWindow zeroes
                    meAmendMismatchCount++;
                    fault(OrderFaultKind.ME_AMEND_MISMATCH, o, 0L, o.pendingExpectedOldRemaining);
                }
                deferUpTo(o, DispatchKind.AMEND.code()); // M9
                clearPending(o);
                abortReplace(o, CoreRejectReason.ME_REJECTED, now);
                afterWindow(o, now);
                break;
            case RESULT_UNKNOWN_LEG:
            case RESULT_NOT_OWNER:
            case RESULT_UNKNOWN_MARKET:
                deferUpTo(o, DispatchKind.AMEND.code()); // M9
                clearPending(o);
                abortReplace(o, meWhy(v.result), now);
                afterWindow(o, now);
                break;
            case RESULT_CONFLICT:
                quarantine(o, now); // The window stays open
                break;
            case RESULT_CAPACITY:
                setCapacityWait(o);
                capacityOutcome(o.orderId, o.userId, o.marketId);
                break;
            case RESULT_RELEASED:
                meReleaseEarlyCount++;
                fault(OrderFaultKind.ME_RELEASE_EARLY, o, 0L, v.commandIdLow);
                markReleased(o);
                clearPending(o);
                gateMarket(o.marketId);
                abortReplace(o, CoreRejectReason.ME_RELEASED, now); // live on the old leg with its old hold
                afterWindow(o, now);
                break;
            default: // RESULT_INVALID
                meInvalidCount++;
                fault(OrderFaultKind.ME_INVALID, o, 0L, v.commandIdLow);
                gateMarket(o.marketId);
                deferUpTo(o, DispatchKind.AMEND.code()); // M10
                clearPending(o);
                abortReplace(o, CoreRejectReason.ME_INVALID, now);
                afterWindow(o, now);
                break;
        }
    }

    private static CoreRejectReason meWhy(final int result) {
        return result == RESULT_REJECTED ? CoreRejectReason.ME_REJECTED
                : result == RESULT_UNKNOWN_LEG ? CoreRejectReason.ME_UNKNOWN_LEG
                : result == RESULT_NOT_OWNER ? CoreRejectReason.NOT_OWNER : CoreRejectReason.UNKNOWN_MARKET;
    }

    /** Table D, an unmatched outcome (first matching row). */
    private void unmatchedV3(final MeOutcomeView v, final CoreOrder o, final long now) {
        final long h = v.commandIdHigh;
        final boolean dead = o == null && h >= 1 && h < ledger.getNextOrderId();
        final ReleaseBacklog.Entry b = dead ? backlog.get(h) : null;
        final long legId = v.orderId;
        final boolean lateApply = v.result == RESULT_APPLIED
                && (v.commandKind == DispatchKind.CREATE.code() || v.commandKind == DispatchKind.AMEND.code());
        if (b != null && b.stage == ReleaseBacklog.STAGE_ORPHAN_CANCEL
                && v.commandIdLow == (((long) b.attempt << 2) | DispatchKind.CANCEL.code())) {
            orphanOutcome(b, v); // U0, first
            return;
        }
        if (v.result == RESULT_RELEASED) {
            releasedLateCount++; // U1
            return;
        }
        if (o != null) {
            if (v.result == RESULT_APPLIED && legId != 0 && legId == o.currentLegId) {
                redundantOutcomeCount++; // U2
            } else {
                staleOutcomeCount++; // U3
            }
            return;
        }
        if (dead && b != null && b.scope == ReleaseBacklog.SCOPE_ORDER && lateApply && legId > b.legId) {
            // U5 (handoff): a late copy applied after the core ended the order; never a second release
            lateApplyOnDeadOrderCount++;
            fault(OrderFaultKind.ME_LEG_LIVE, h, b.userId, b.marketId, 0L, legId);
            gateMarket(b.marketId);
            if (b.stage == ReleaseBacklog.STAGE_RELEASE) {
                b.legId = legId; // the coming LEG_LIVE (C4) cancels this leg; the minted orphan frame stays frozen
            }
            return;
        }
        if (dead && b == null && lateApply && legId > 0) {
            // U5b: no backlog entry (abandoned or confirmed); cannot come from a correct ME
            lateApplyOnDeadOrderCount++;
            fault(OrderFaultKind.ME_LEG_LIVE, h, v.userId, v.marketId, 0L, legId);
            if (ledger.coreConfig().market(v.marketId) != null) {
                gateMarket(v.marketId);
            } else {
                ledger.suspendGateInternally(OrderEntryGate.GLOBAL, GateReason.ME_BEHAVIOR);
            }
            return;
        }
        if (dead && b != null && v.result == RESULT_APPLIED && b.scope == ReleaseBacklog.SCOPE_ORDER && legId <= b.legId) {
            redundantOutcomeCount++; // U6: the outcome after the ME's own terminal (IOC and G9 shapes)
            return;
        }
        staleOutcomeCount++; // U7
    }

    /** Table D row U0: the outcome of an orphan cancel (rows E1-E4). */
    private void orphanOutcome(final ReleaseBacklog.Entry b, final MeOutcomeView v) {
        if (v.result != RESULT_CAPACITY) {
            clearOrphanWait(b.orderId);
        }
        switch (v.result) {
            case RESULT_APPLIED:
            case RESULT_REJECTED:
            case RESULT_UNKNOWN_LEG:
            case RESULT_NOT_OWNER:
            case RESULT_UNKNOWN_MARKET: {
                // E1 / E2: the leg was cancelled (its CANCELLED terminal preceded, stale) or is not live: M12 ORDER
                final int row = v.result == RESULT_APPLIED ? ROW_E1 : ROW_E2;
                mintRelease(b.orderId, ((long) b.attempt << 2) | 3, ReleaseBacklog.SCOPE_ORDER, null);
                b.orphanTries = 1;
                ledger.eventSink().onReleaseEffect(b.orderId, b.floor, ReleaseScope.ORDER, null, row);
                break;
            }
            case RESULT_CAPACITY:
                capacityOutcome(b.orderId, b.userId, b.marketId); // E4: stays, the resync re-offers it
                if (orphanCapacityWait.add(b.orderId)) {
                    capacityParked++; // review
                }
                ledger.eventSink().onReleaseEffect(b.orderId, b.floor, ReleaseScope.ORDER, null, ROW_E4);
                break;
            default:
                // E3 (CONFLICT, RELEASED, INVALID): parked, alarmed; the market stays gated until ADMIN OPEN
                park(b);
                fault(OrderFaultKind.ME_LEG_LIVE, b.orderId, b.userId, b.marketId, 0L, b.legId);
                ledger.eventSink().onReleaseEffect(b.orderId, b.floor, ReleaseScope.ORDER, null, ROW_E3);
                break;
        }
    }

    /**
     * MeCommandRelease 67 content: the root link check and clamp, then each group entry in
     * order against the backlog, first matching row of C1-C6. Releases nothing from any hold.
     */
    public void applyReleaseV3(final MeReleaseView v, final long timestamp) {
        ledger.observeLogTime(timestamp);
        linkCheck(v.ledgerSize, v.ledgerCapacity, false, false);
        for (int i = 0; i < v.count; i++) {
            releaseEntry(v.commandIdHigh[i], v.idLowFloor[i], v.scope[i], v.result[i]);
        }
        endApply();
    }

    private void releaseEntry(final long h, final long f, final int sc, final int r) {
        final ReleaseBacklog.Entry b = backlog.get(h);
        final ReleaseScope scope = scopeOf(sc);
        final ReleaseResult result = ReleaseResult.fromCode(r);
        CoreOrder forgotten = null;
        int row;
        if (r != RESULT_LEG_LIVE_RELEASE) {
            if (sc == ReleaseBacklog.SCOPE_ORDER && b != null) {
                dropEntry(b); // C1: ORDER APPLIED proves no leg rests, NOOP that h was tombstoned
                releaseConfirmedCount++;
                row = ROW_C1;
            } else if (sc == ReleaseBacklog.SCOPE_UP_TO && b != null && b.scope == ReleaseBacklog.SCOPE_UP_TO && f >= b.floor) {
                final CoreOrder o = orders.get(h);
                forgotten = forgetting(o) ? o : null;
                dropEntry(b); // C2: dominance
                releaseConfirmedCount++;
                row = ROW_C2;
            } else {
                releaseConfirmStaleCount++; // C3
                row = ROW_C3;
            }
        } else if (b != null && b.scope == ReleaseBacklog.SCOPE_ORDER && b.stage == ReleaseBacklog.STAGE_RELEASE && f == b.floor) {
            // W4: a leg of h still rests at the ME
            legLiveCount++;
            fault(OrderFaultKind.ME_LEG_LIVE, h, b.userId, b.marketId, 0L, b.legId);
            gateMarket(b.marketId);
            if (b.orphanTries == 0) {
                if (b.legId == 0) {
                    park(b); // C4 with no known leg
                } else {
                    b.attempt++;
                    backlog.setStage(b, ReleaseBacklog.STAGE_ORPHAN_CANCEL);
                    mintOrphanCancel(b); // C4; from here the frame's fields are frozen
                }
                row = ROW_C4;
            } else {
                park(b); // C5: the second LEG_LIVE after an orphan round
                row = ROW_C5;
            }
        } else {
            legLiveDuplicateCount++; // C6: dedupe per order across forwarder copies
            row = ROW_C6;
        }
        ledger.eventSink().onReleaseEffect(h, f, scope, result, row);
        if (forgotten != null) {
            endForgotten(forgotten, ledger.getLastLogTime());
        }
    }

    /**
     * Section 2 defaults for the signatures and every caller: orderType and side from the
     * matched record (0 when none), appliedPosition = egressSeq, status 0 / 4 / -1 by result, timeInForce and
     * expectedOldRemaining as the matched pending dispatch was minted (0 when none), ledgerSize = meLedgerSize (the bound
     * meLedgerCapacity for a CAPACITY result), ledgerCapacity = meLedgerCapacity, behaviorVersion =
     * meBehaviorVersion.
     */
    public MeOutcomeView outcomeWithDefaults(final MeOutcomeView v, final long egressSeq, final long journalSeq,
                                             final long commandIdHigh, final long commandIdLow, final long userId,
                                             final long omsOrderId, final long oldOrderId, final long price, final long quantity,
                                             final long budget, final int marketId, final int commandKind, final int result,
                                             final long legId, final int reason, final boolean oldCancelled,
                                             final long meTimestamp, final long meEpoch) {
        v.reset();
        v.egressSeq = egressSeq;
        v.journalSeq = journalSeq;
        v.meEpoch = meEpoch;
        v.commandIdHigh = commandIdHigh;
        v.commandIdLow = commandIdLow;
        v.userId = userId;
        v.omsOrderId = omsOrderId;
        v.oldOrderId = oldOrderId;
        v.price = price;
        v.quantity = quantity;
        v.budget = budget;
        v.marketId = marketId;
        v.commandKind = commandKind;
        v.result = result;
        v.orderId = legId;
        v.reason = reason;
        v.oldCancelled = oldCancelled;
        v.meTimestamp = meTimestamp;
        v.appliedPosition = egressSeq;
        v.status = result == RESULT_APPLIED ? 0 : result == RESULT_REJECTED ? ST_REJECTED : -1;
        final CoreOrder o = orders.get(commandIdHigh);
        if (o != null) {
            v.orderType = meOrderType(o);
            v.orderSide = o.side;
            if (o.has(CoreOrder.F_DISPATCH_PENDING) && commandIdLow == (((long) o.attempt << 2) | kindCodeOf(o.pendingKind))) {
                final DispatchKind kind = o.pendingKind == CoreOrder.PK_CANCEL ? DispatchKind.CANCEL
                        : o.pendingKind == CoreOrder.PK_AMEND ? DispatchKind.AMEND : DispatchKind.CREATE;
                v.timeInForce = kind == DispatchKind.CREATE ? createTimeInForce(o) : 0;
                v.expectedOldRemaining = kind == DispatchKind.AMEND ? o.pendingExpectedOldRemaining : 0L;
            }
        }
        v.ledgerCapacity = ledger.feed().meLedgerCapacity();
        v.ledgerSize = result == RESULT_CAPACITY ? v.ledgerCapacity : meLedgerSize;
        v.behaviorVersion = ledger.feed().meBehaviorVersion();
        return v;
    }

    // ---------------------------------------------------------------- restore (sections 2 and 11) and derived state

    /** Section 11 restore: one backlog entry exactly as read (checked by {@link #meLinkRestoreBreach}). */
    public void restoreBacklogEntry(final ReleaseBacklog.Entry e) {
        backlog.restore(e);
    }

    /** Section 11 restore: the ME link head. */
    public void restoreMeLink(final long ledgerSize, final boolean high) {
        this.meLedgerSize = ledgerSize;
        this.capacityHigh = high;
    }

    /**
     * Rebuild side reservations, the index (live {@code F_DISPATCH_PENDING} records
     * and the backlog's RELEASE and ORPHAN_CANCEL entries, sorted by seq), and the maintained gauges.
     */
    public void rebuildDerived() {
        for (final UserRisk u : users.values()) {
            u.clearReservations();
            for (int market = 1; market < ledger.coreConfig().marketSlots(); market++) {
                if (!u.withinLimit(market, markets[market].maxPositionPerMarket)) {
                    throw new IllegalStateException("restored position exceeds limit for user " + u.userId + " market " + market);
                }
            }
        }
        final int n = orders.size() + backlog.size();
        final long[] seqs = new long[n];
        final long[] refs = new long[n];
        final int[] tags = new int[n];
        final int[] k = {0};
        final long[] parked = {0L};
        final long[] quarantined = {0L};
        final long[] entries = {0L};
        for (int market = 1; market < working.length; market++) {
            working[market] = notHalted(market);
            publishMarketState(market);
        }
        waitingIcebergs.clear();
        Arrays.fill(held, false);
        orders.forEachByOrderId(o -> {
            restoreReservation(o);
            if (isHeld(o)) {
                held[o.marketId] = true;
            }
            if (o.status != ST_PENDING_TRIGGER && (waitsForRefill(o) || isHeld(o))) {
                waitingIcebergs.add(o.orderId);
            }
            if (o.has(CoreOrder.F_DISPATCH_PENDING)) {
                seqs[k[0]] = o.pendingDispatchSeq;
                refs[k[0]] = o.orderId;
                tags[k[0]] = PendingDispatchIndex.TAG_TRADING;
                k[0]++;
                if (o.pendingKind != CoreOrder.PK_CANCEL) {
                    entries[0]++;
                }
            }
            if (o.has(CoreOrder.F_ME_CAPACITY_WAIT)) {
                parked[0]++;
            }
            if (o.has(CoreOrder.F_QUARANTINED)) {
                quarantined[0]++;
            }
        });
        backlog.forEachByOrderId(b -> {
            if (b.stage != ReleaseBacklog.STAGE_PARKED) {
                seqs[k[0]] = b.dispatchSeq;
                refs[k[0]] = b.orderId;
                tags[k[0]] = b.stage == ReleaseBacklog.STAGE_RELEASE ? PendingDispatchIndex.TAG_RELEASE : PendingDispatchIndex.TAG_ORPHAN;
                k[0]++;
            }
        });
        for (int market = 1; market < held.length; market++) {
            sweepHeld(market);
        }
        index.rebuild(seqs, refs, tags, k[0]);
        orphanCapacityWait.clear(); // Node-local, not snapshotted
        capacityParked = parked[0];
        quarantinedLive = quarantined[0];
        pendingEntries = entries[0];
        deferredCount = 0;
        refreshGauges();
    }

    private void restoreReservation(final CoreOrder o) {
        final UserRisk u = users.get(o.userId);
        if (u == null || o.marketId < 1 || o.marketId >= ledger.coreConfig().marketSlots() || (o.side != SIDE_BUY && o.side != SIDE_SELL)
                || o.quantity <= 0 || o.filledQty < 0 || o.filledQty >= o.quantity || o.remainingQty != o.quantity - o.filledQty
                || (o.has(CoreOrder.F_REPLACE_PENDING) && (o.pendingQuantity < 1 || o.pendingLegQty > o.pendingQuantity
                || o.pendingExpectedOldRemaining < o.remainingQty))) {
            throw new IllegalStateException("invalid position reservation for restored order " + o.orderId);
        }
        final long quantity = o.fillableQuantity();
        final long projected = u.projected(o.marketId, o.side, quantity);
        if (projected == Long.MIN_VALUE || Math.abs(projected) > markets[o.marketId].maxPositionPerMarket) {
            throw new IllegalStateException("restored order " + o.orderId + " exceeds position limit");
        }
        u.reserve(o.marketId, o.side, quantity);
    }

    /**
     * On every restored record (5.0: each with its live rule); null when they hold, else the first breach.
     */
    public String orderRestoreBreach() {
        final String[] breach = new String[1];
        for (int id = 0; id < ledger.coreConfig().marketSlots(); id++) {
            final MarketRisk m = markets[id];
            if (m.stopsWait ? m.stopsWaitTradeId < 0 || m.stopsWaitTradeId > m.lastTradeId
                    : m.stopsWaitTradeId != 0 && m.stopsWaitTradeId != MarketRisk.NEVER_WORKED) {
                return "market " + id + " stopsWait " + m.stopsWait + " with trade id " + m.stopsWaitTradeId + " (last trade "
                        + m.lastTradeId + ")";
            }
            if (m.stopsWaitTradeId == MarketRisk.NEVER_WORKED && notHalted(id)) {
                return "market " + id + " works but says it never did";
            }
        }
        orders.forEachByOrderId(o -> {
            if (breach[0] != null) {
                return;
            }
            if ((o.userId < 1 || ledger.coreConfig().market(o.marketId) == null || o.side < 0 || o.side > 1 || o.orderType < 0
                    || o.orderType > 6 || o.timeInForce < 0 || o.timeInForce > 3 || o.attempt < 0 || o.currentLegId < 0
                    || o.oldLegId < 0 || o.orderId < 1)) {
                // review Q4: the identity M11 copies into an ORDER entry, range-checked as admission (applyCreate) checks it,
                // the live rule of the 5.0 row; refused here instead of at the snapshot after M11 copies it
                breach[0] = "order " + o.orderId + " has an identity outside the admission ranges (user " + o.userId + ", market "
                        + o.marketId + ", side " + o.side + ", type " + o.orderType + ", tif " + o.timeInForce + ", attempt "
                        + o.attempt + ", legs " + o.currentLegId + "/" + o.oldLegId + ")";
            } else if (o.holdAssetId != (o.side == SIDE_BUY ? ledger.coreConfig().market(o.marketId).quoteAssetId()
                    : ledger.coreConfig().market(o.marketId).baseAssetId())) {
                breach[0] = "order " + o.orderId + " hold asset differs from its market";
            } else if ((o.stateFlags & ~CoreOrder.KNOWN_STATE_FLAGS) != 0) {
                breach[0] = "order " + o.orderId + " carries state flag bits 0x" + Integer.toHexString(o.stateFlags);
            } else if (o.has(CoreOrder.F_ME_CAPACITY_WAIT) && !o.has(CoreOrder.F_DISPATCH_PENDING)) {
                breach[0] = "order " + o.orderId + " is ME_CAPACITY_WAIT without a pending dispatch";
            } else if (o.has(CoreOrder.F_DISPATCH_PENDING) ? !mintable(o.mintBehaviour) : o.mintBehaviour != 0) {
                breach[0] = "order " + o.orderId + " carries the mint behaviour " + o.mintBehaviour
                        + (o.has(CoreOrder.F_DISPATCH_PENDING) ? ", which this state cannot have minted under"
                        : " without a pending dispatch");
            } else if (o.has(CoreOrder.F_EXIT_WAITING)
                    && !(o.has(CoreOrder.F_QUARANTINED) && o.has(CoreOrder.F_CANCEL_PENDING))) {
                breach[0] = "order " + o.orderId + " has a waiting quarantine exit without the quarantine and the cancel request";
            } else if (o.has(CoreOrder.F_EXIT_ASKED)
                    && !(o.has(CoreOrder.F_QUARANTINED) && o.has(CoreOrder.F_CANCEL_PENDING))) {
                breach[0] = "order " + o.orderId + " has an asked quarantine exit without the quarantine and the cancel request";
            } else if (o.has(CoreOrder.F_ADMIN_CANCEL) && !o.has(CoreOrder.F_CANCEL_PENDING)) {
                breach[0] = "order " + o.orderId + " has an ADMIN's cancel without the cancel request";
            } else if ((o.pendingLegQty != 0 || o.pendingExpectedOldRemaining != 0) && !o.has(CoreOrder.F_REPLACE_PENDING)) {
                breach[0] = "order " + o.orderId + " carries an amend reference outside a replace window";
            } else if (o.hasPendingClientOrderId() && !o.has(CoreOrder.F_REPLACE_PENDING)) {
                breach[0] = "order " + o.orderId + " carries a pending clientOrderId outside a replace window";
            } else if (o.hasPendingClientOrderId() && o.pendingClientOrderIdHigh == o.clientOrderIdHigh
                    && o.pendingClientOrderIdLow == o.clientOrderIdLow) {
                breach[0] = "order " + o.orderId + " has a pending clientOrderId equal to its own";
            } else if (o.has(CoreOrder.F_REPLACE_PENDING) && (o.pendingLegQty < 1 || o.pendingExpectedOldRemaining < 1
                    || o.pendingExpectedOldRemaining != o.quantity - o.pendingQuantity + o.pendingLegQty)) {
                breach[0] = "order " + o.orderId + " has an amend reference that breaks 3.7 (leg " + o.pendingLegQty + ", eor "
                        + o.pendingExpectedOldRemaining + ", qty " + o.quantity + ", pendingQty " + o.pendingQuantity + ")";
            } else if (o.protectionPrice < 0 || (o.protectionPrice > 0) != (meOrderType(o) == TYPE_MARKET
                    && o.status != ST_PENDING_TRIGGER)) {
                breach[0] = "order " + o.orderId + " of type " + o.orderType + " and status " + o.status
                        + " carries the worst price " + o.protectionPrice;
            } else if (o.has(CoreOrder.F_DISPATCH_PENDING) ? o.lastKind != o.pendingKind
                    : o.lastKind < CoreOrder.PK_NONE || o.lastKind > CoreOrder.PK_AMEND) {
                breach[0] = "order " + o.orderId + " says its last command was of kind " + o.lastKind + ", pending is "
                        + o.pendingKind;
            } else if ((o.lastKind == CoreOrder.PK_NONE) != (o.status == ST_PENDING_TRIGGER)) {
                breach[0] = "order " + o.orderId + " of status " + o.status + " says its last command was of kind " + o.lastKind;
            } else if (waitsForRefill(o) && !o.has(CoreOrder.F_CANCEL_PENDING) && (o.currentLegId != 0 || working(o.marketId))) {
                breach[0] = "order " + o.orderId + " waits for its next slice with leg " + o.currentLegId + " in market "
                        + o.marketId + (working(o.marketId) ? ", which works" : "");
            }
        });
        return breach[0];
    }

    /** A behaviour a pending command can carry: one this build has the rule of, not above the recorded one. */
    private boolean mintable(final int behaviour) {
        return behaviour <= ledger.recordedBehaviorVersion() && ledger.coreConfig().table().runs(behaviour);
    }

    /** Rules 1-7 against the restored sections 2, 8, 10 and 11; null when they hold, else the first breach. */
    public String meLinkRestoreBreach() {
        final long cap = ledger.feed().meLedgerCapacity();
        if (meLedgerSize < 0 || meLedgerSize > cap) {
            return "meLedgerSize " + meLedgerSize + " outside [0, " + cap + "]";
        }
        final long next = ledger.getNextOrderId();
        final long head = ledger.getDispatchSeq();
        final String[] breach = new String[1];
        final long[] previous = {0L};
        final org.agrona.collections.LongHashSet seqs = new org.agrona.collections.LongHashSet();
        final boolean cancelsOnly = cancelsOnly();
        orders.forEachByOrderId(o -> {
            if (o.has(CoreOrder.F_DISPATCH_PENDING)) {
                seqs.add(o.pendingDispatchSeq);
            }
            if (cancelsOnly && breach[0] == null && pendingEntryId(o) >= 0 && o.has(CoreOrder.F_CANCEL_PENDING) && !brokenLink(o)
                    && !forgetting(o)) {
                breach[0] = "order " + o.orderId + ": its cancel or expiry was accepted while the exchange only cancels, and no"
                        + " release of its pending command is there";
            }
        });
        backlog.forEachByOrderId(b -> {
            if (breach[0] != null) {
                return;
            }
            final String what = "backlog entry " + b.orderId + " " + b;
            if (b.orderId <= previous[0] || b.orderId < 1 || b.orderId >= next) {
                breach[0] = what + ": orderId outside [1, " + next + ") or not ascending";
                return;
            }
            previous[0] = b.orderId;
            if (b.scope < 0 || b.scope > 1 || b.stage < 0 || b.stage > 2 || b.orphanTries < 0 || b.orphanTries > 1) {
                breach[0] = what + ": scope, stage or orphanTries out of range";
                return;
            }
            final CoreOrder o = orders.get(b.orderId);
            if (b.scope == ReleaseBacklog.SCOPE_UP_TO) {
                if (o == null || o.has(CoreOrder.F_ME_RELEASED) || b.stage != ReleaseBacklog.STAGE_RELEASE || b.orphanTries != 0
                        || b.userId != 0 || b.legId != 0 || b.marketId != 0 || b.attempt != 0 || b.side != 0 || b.meOrderType != 0
                        || b.floor < 0 || b.floor >= ((((long) o.attempt) << 2) | 3)) {
                    breach[0] = what + ": an UP_TO entry breaks rule 3";
                    return;
                }
            } else {
                final boolean identity = b.userId >= 1 && ledger.coreConfig().market(b.marketId) != null && b.side >= 0 && b.side <= 1
                        && b.meOrderType >= 0 && b.meOrderType <= 2 && b.legId >= 0 && b.attempt >= 0 && b.floor >= 3;
                final long first = (((long) b.attempt) << 2) | 3;
                final long second = ((((long) b.attempt) - 1) << 2) | 3;
                final boolean stageOk;
                switch (b.stage) {
                    case ReleaseBacklog.STAGE_RELEASE: stageOk = b.floor == first; break;
                    case ReleaseBacklog.STAGE_ORPHAN_CANCEL:
                        stageOk = b.attempt >= 1 && b.floor == second && b.legId >= 1 && b.orphanTries == 0;
                        break;
                    default: stageOk = b.floor == first || (b.attempt >= 1 && b.floor == second); break;
                }
                if (o != null || !identity || !stageOk
                        || (b.orphanTries == 1 && b.stage == ReleaseBacklog.STAGE_ORPHAN_CANCEL)) {
                    breach[0] = what + ": an ORDER entry breaks rule 4 or 6";
                    return;
                }
                final com.openexchange.core.domain.Account acct = ledger.account(b.userId);
                if (acct != null && acct.holdAssetId(b.orderId) >= 0) {
                    breach[0] = what + ": the account of user " + b.userId + " still holds under the ORDER entry (rule 7)";
                    return;
                }
            }
            if (b.stage == ReleaseBacklog.STAGE_PARKED ? b.mintBehaviour != 0 : !mintable(b.mintBehaviour)) {
                breach[0] = what + ": mint behaviour " + b.mintBehaviour + " at stage " + b.stage;
                return;
            }
            if (b.dispatchSeq < 1 || b.dispatchSeq > head || !seqs.add(b.dispatchSeq)) {
                breach[0] = what + ": dispatchSeq outside [1, " + head + "] or not unique (rule 5)";
            }
        });
        return breach[0];
    }

    /** Diagnostic D1 (counted, never a refusal): ME_CAPACITY on GLOBAL without capacityHigh. */
    public void countRestoreDiagnostics() {
        if (globalHas(GateReason.ME_CAPACITY) && !capacityHigh) {
            restoreCapacityBitWithoutHighCount++;
        }
    }

    // ---------------------------------------------------------------- reads (metrics, tests)

    public ReleaseBacklog backlog() { return backlog; }
    public PendingDispatchIndex dispatchIndex() { return index; }
    public long meLedgerSize() { return meLedgerSize; }
    public boolean capacityHigh() { return capacityHigh; }
    public long releaseMintedUpToCount() { return releaseMintedUpToCount; }
    public long releaseMintedOrderCount() { return releaseMintedOrderCount; }
    public long releaseSupersededCount() { return releaseSupersededCount; }
    public long releaseConfirmedCount() { return releaseConfirmedCount; }
    public long releaseConfirmStaleCount() { return releaseConfirmStaleCount; }
    public long releaseAbandonedCount() { return releaseAbandonedCount; }
    public long releaseSkippedCount() { return releaseSkippedCount; }
    public long legLiveCount() { return legLiveCount; }
    public long legLiveDuplicateCount() { return legLiveDuplicateCount; }
    public long orphanCancelCount() { return orphanCancelCount; }
    public long parkedCount() { return parkedCount; }
    public long releasedLateCount() { return releasedLateCount; }
    public long meInvalidCount() { return meInvalidCount; }
    public long meReleaseEarlyCount() { return meReleaseEarlyCount; }
    public long meAmendMismatchCount() { return meAmendMismatchCount; }
    public long capacityWhileOpenCount() { return capacityWhileOpenCount; }
    public long capacityOutcomeCount() { return capacityOutcomeCount; }
    public long meLinkMismatchCount() { return meLinkMismatchCount; }
    public long meLedgerSizeClampedCount() { return meLedgerSizeClampedCount; }
    public long lateApplyOnDeadOrderCount() { return lateApplyOnDeadOrderCount; }
    public long legZeroRefusedCount() { return legZeroRefusedCount; }
    public long terminalWithPendingCreateCount() { return terminalWithPendingCreateCount; }
    public long restoreCapacityBitWithoutHighCount() { return restoreCapacityBitWithoutHighCount; }
    /** Index slots the last RequestPendingDispatch reply visited (test hook, G7). */
    public long pendingReplyVisited() { return pendingReplyVisited; }
    public long capacityParked() { return capacityParked; }
    /** Pending creates and amends that are not given because the exchange only cancels. */
    public long dispatchWithheld() { return cancelsOnly() ? pendingEntries : 0L; }
    public long quarantinedLive() { return quarantinedLive; }
    /** Quarantine exits this node answered with {@code result}. */
    public long quarantineExits(final ExitResult result) { return quarantineExits[result.ordinal()]; }
    public long pendingOldestSeq() { return pendingOldestSeq; }
    public long oldestReleaseSeq() { return oldestReleaseSeq; }
    public long backlogRelease() { return backlog.count(ReleaseBacklog.STAGE_RELEASE); }
    public long backlogOrphan() { return backlog.count(ReleaseBacklog.STAGE_ORPHAN_CANCEL); }
    public long backlogParked() { return backlog.count(ReleaseBacklog.STAGE_PARKED); }

    // ---------------------------------------------------------------- AmendOrder, QuarantineOrder, queries

    /** AmendOrder (52). Contract §3.4 (lifecycle B7). */
    public void applyAmend(final AmendOrderCommand c, final long timestamp) {
        if (ledger.refuseUnconfigured()) {
            return;
        }
        amendBody(c, timestamp);
        endApply();
    }

    private void amendBody(final AmendOrderCommand c, final long timestamp) {
        ledger.observeLogTime(timestamp);
        final long now = ledger.getLastLogTime();
        final CoreEventSink sink = ledger.eventSink();
        if (!c.hasRequestId()) {
            rejectAmend(sink, c, CoreRejectReason.MISSING_REQUEST_ID, 0, now, false);
            return;
        }
        final RequestTable.Entry seen = decided(c.userId, c.requestIdHigh, c.requestIdLow);
        if (seen != null) {
            if (!seen.matches(RequestTable.KIND_AMEND, c.fingerprint())) {
                rejectAmend(sink, c, CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, seen.requestSeq, now, false);
                return;
            }
            if (seen.reason != 0) {
                rejectAmend(sink, c, reasonOf(seen.reason), 0, now, false);
                return;
            }
            final CoreOrder live = orders.get(seen.orderId);
            sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, seen.orderId, c.userId,
                    live == null ? 0 : live.marketId, live == null ? OrderStatus.PENDING_REPLACE : statusOf(live), true,
                    live == null ? 0 : live.holdAssetId, live == null ? 0L : live.holdAmount, now, live == null ? 0L : live.eventSeq,
                    filledOf(live), remainingOf(live), cumQuoteOf(live));
            return;
        }
        final CoreRejectReason heldBack = ledger.orderRefusal();
        if (heldBack != null) {
            rejectAmend(sink, c, heldBack, 0L, now, false);
            return;
        }
        final CoreOrder o = orders.get(c.orderId);
        if (o == null) {
            rejectAmend(sink, c, CoreRejectReason.UNKNOWN_ORDER, c.orderId, now, false);
            return;
        }
        if (o.userId != c.userId) {
            rejectAmend(sink, c, CoreRejectReason.NOT_OWNER, c.orderId, now, false);
            return;
        }
        if (o.isTerminal() || o.has(CoreOrder.F_QUARANTINED) || o.has(CoreOrder.F_CANCEL_PENDING)
                || (o.has(CoreOrder.F_DISPATCH_PENDING) && o.pendingKind == CoreOrder.PK_CREATE)
                || (o.orderType != TYPE_LIMIT && o.orderType != TYPE_LIMIT_MAKER)
                || o.remainingQty == 0    // Defensive NOT_OPEN (structurally unreachable)
                || o.has(CoreOrder.F_IOC) || o.has(CoreOrder.F_FOK)) {
            // (coordinator 2026-10-27): the native ME never rests an IOC/FOK, so an amend of one has no
            // meaning; admitting it let the ME's kill terminal be taken for the replace's old-leg cancel and strand the hold
            rejectAmend(sink, c, CoreRejectReason.NOT_OPEN, c.orderId, now, false);
            return;
        }
        if (o.has(CoreOrder.F_REPLACE_PENDING)) {
            rejectAmend(sink, c, CoreRejectReason.AMEND_PENDING, c.orderId, now, false);
            return;
        }
        if (!ledger.gate().admits(o.marketId)) {
            rejectAmend(sink, c, entryRefusal(o.marketId), o.marketId, now, false);
            return;
        }
        final Account owner = ledger.account(c.userId);
        if (owner != null && owner.newOrdersBlocked()) {
            rejectAmend(sink, c, CoreRejectReason.ACCOUNT_LOCKED, 0, now, false);
            return;
        }
        final CoreRejectReason amendShape = behaviourShape(o.marketId, c.newPrice == 0 ? o.price : c.newPrice, 0L,
                c.newQuantity == 0 ? o.quantity : c.newQuantity);
        if (amendShape != null) {
            rejectAmend(sink, c, amendShape, c.newPrice, now, false);
            return;
        }
        // v11 newClientOrderId: 0/0 is the one "keep" value. A half equal to the SBE int64 null value is no id and no
        // keep: INVALID, never reserved (detail = the null value)
        if (c.newClientOrderIdHigh == AmendOrderCommand.CLIENT_ORDER_ID_NULL
                || c.newClientOrderIdLow == AmendOrderCommand.CLIENT_ORDER_ID_NULL) {
            rejectAmend(sink, c, CoreRejectReason.INVALID, AmendOrderCommand.CLIENT_ORDER_ID_NULL, now, false);
            return;
        }
        // Naming the order's own id changes nothing (no reservation, as 0/0); a new one must be free among the user's
        // ACTIVE orders (as at create, reserved ids of open replace windows included); detail = the order that holds it
        final boolean newClientId = (c.newClientOrderIdHigh != 0 || c.newClientOrderIdLow != 0)
                && (c.newClientOrderIdHigh != o.clientOrderIdHigh || c.newClientOrderIdLow != o.clientOrderIdLow);
        if (newClientId) {
            final long holder = orders.activeByClientId(c.userId, c.newClientOrderIdHigh, c.newClientOrderIdLow);
            if (holder != 0) {
                rejectAmend(sink, c, CoreRejectReason.DUPLICATE_CLIENT_ORDER_ID, holder, now, false);
                return;
            }
        }
        // only an amend to a smaller quantity that needs no more hold may use the reserve: any other is like a new order
        final boolean reduces = c.newQuantity > o.filledQty && c.newQuantity < o.quantity && c.newPrice >= 0
                && (o.side == SIDE_SELL || c.newPrice <= o.price);
        if (noRoomFor(reduces)) {
            rejectAmend(sink, c, CoreRejectReason.TOO_MANY_PENDING_REQUESTS, ledger.limits().maxRememberedRequests(), now, false);
            return;
        }
        final MarketRisk m = markets[o.marketId];
        final UserRisk u = userOrCreate(c.userId);
        u.roll(time(), oneSecond, oneMinute, now);
        if (u.secCount >= m.maxOrdersPerSec || u.minCount >= m.maxOrdersPerMin) {
            rejectAmend(sink, c, CoreRejectReason.RATE_LIMIT, u.secCount >= m.maxOrdersPerSec ? m.maxOrdersPerSec : m.maxOrdersPerMin, now, false);
            return;
        }
        u.secCount++;
        u.minCount++;
        if (m.breakerTripped()) {
            rejectAmend(sink, c, CoreRejectReason.CIRCUIT_BREAKER, o.marketId, now, true);
            return;
        }
        final long newPrice = c.newPrice == 0 ? o.price : c.newPrice;
        final long newQty = c.newQuantity == 0 ? o.quantity : c.newQuantity;
        final long legQty = newQty - o.filledQty;
        if (c.newPrice < 0 || c.newQuantity < 0 || (c.newPrice == 0 && c.newQuantity == 0) || legQty <= 0) {
            rejectAmend(sink, c, CoreRejectReason.INVALID, legQty, now, true);
            return;
        }
        if (newQty < m.minQuantity) {
            rejectAmend(sink, c, CoreRejectReason.SIZE_TOO_SMALL, m.minQuantity, now, true);
            return;
        }
        if (newQty > m.maxQuantity) {
            rejectAmend(sink, c, CoreRejectReason.SIZE_TOO_LARGE, m.maxQuantity, now, true);
            return;
        }
        if (!FixedPoint.multiplyFits(newPrice, legQty) || !FixedPoint.multiplyFits(newPrice, newQty)) {
            rejectAmend(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, newPrice, now, true);
            return;
        }
        final long legNotional = FixedPoint.multiply(newPrice, legQty);
        if ((o.side == SIDE_BUY && legNotional <= 0) || legNotional < m.minNotional) {
            rejectAmend(sink, c, CoreRejectReason.NOTIONAL_TOO_SMALL, legNotional, now, true);
            return;
        }
        if (legNotional > m.maxNotional) {
            rejectAmend(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, legNotional, now, true);
            return;
        }
        if (m.lastTradePrice > 0 && m.priceCollarBps > 0) {
            final long dev = Math.abs(newPrice - m.lastTradePrice);
            final long limit = bps(m.lastTradePrice, m.priceCollarBps);
            if (dev > limit) {
                rejectAmend(sink, c, CoreRejectReason.PRICE_COLLAR, limit, now, true);
                return;
            }
        }
        // A reduction frees room only when the matching engine confirms the new leg.
        final long increase = Math.max(0L, legQty - o.remainingQty);
        final long projected = u.projected(o.marketId, o.side, increase);
        if (projected == Long.MIN_VALUE) {
            rejectAmend(sink, c, CoreRejectReason.INVALID, u.position(o.marketId), now, true);
            return;
        }
        if (Math.abs(projected) > m.maxPositionPerMarket) {
            rejectAmend(sink, c, CoreRejectReason.POSITION_LIMIT, projected, now, true);
            return;
        }
        // the hold the window may need at most (amendWorstHold); the accept tops the hold up to it, the resolve only releases
        final long holdTarget = o.side == SIDE_BUY ? FixedPoint.multiply(newPrice, newQty) : newQty;
        final long worst = amendWorstHold(o.side, o.price, newPrice, o.quantity - o.filledQty, legQty);
        if (worst < 0) {
            rejectAmend(sink, c, CoreRejectReason.NOTIONAL_TOO_LARGE, newPrice, now, true);
            return;
        }
        final Account account = ledger.account(c.userId);
        final long holdDelta = Math.max(0L, worst - (account == null ? 0L : account.holdRemaining(o.orderId)));
        if (holdDelta > 0) {
            final RejectReason held = account == null ? RejectReason.INSUFFICIENT_FUNDS
                    : account.hold(o.orderId, o.holdAssetId, holdDelta);
            if (!held.accepted()) {
                rejectAmend(sink, c, CoreRejectReason.INSUFFICIENT_FUNDS, holdDelta, now, true);
                return;
            }
            sink.onBalanceUpdate(c.userId, o.holdAssetId, account.available(o.holdAssetId), account.locked(o.holdAssetId));
        }
        // ---- accepted: window, dispatch, deadline, requestId, ack, event
        u.reserve(o.marketId, o.side, increase);
        o.pendingPrice = newPrice;
        o.pendingQuantity = newQty;
        o.pendingHoldDelta = holdDelta;
        o.pendingHoldTarget = holdTarget;
        o.pendingLegQty = legQty; // Every behaviour: the reply replays the minted bytes
        o.pendingExpectedOldRemaining = o.remainingQty;
        if (newClientId) {
            o.pendingClientOrderIdHigh = c.newClientOrderIdHigh;
            o.pendingClientOrderIdLow = c.newClientOrderIdLow;
            orders.reservePendingClientId(o);
        }
        o.oldLegId = o.currentLegId;
        o.set(CoreOrder.F_REPLACE_PENDING);
        o.status = (byte) ST_PENDING_REPLACE;
        nextCommand(o, CoreOrder.PK_AMEND);
        o.updatedAtUs = now;
        o.replaceDeadlineUs = time().plus(now, replaceWindow);
        ledger.deadlines().add(o.replaceDeadlineUs, o.orderId, DeadlineIndex.KIND_REPLACE);
        dispatch(sink, o);
        remember(c.userId, c.requestIdHigh, c.requestIdLow, c.fingerprint(), now, RequestTable.KIND_AMEND, o.orderId, 0);
        sink.onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, o.orderId, c.userId, o.marketId,
                OrderStatus.PENDING_REPLACE, false, o.holdAssetId, o.holdAmount, now, o.eventSeq,
                o.filledQty, o.remainingQty, o.cumQuoteQty);
        emitEvent(o, EventKind.DISPATCHED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
    }

    private void rejectAmend(final CoreEventSink sink, final AmendOrderCommand c, final CoreRejectReason reason, final long detail,
                             final long now, final boolean remember) {
        countRejected(reason, now);
        sink.onOrderReject(c.correlationId, c.requestIdHigh, c.requestIdLow, c.userId, c.orderId, 0, T_AMEND, reason, 255, detail, now);
        if (remember && c.hasRequestId()) {
            remember(c.userId, c.requestIdHigh, c.requestIdLow, c.fingerprint(), now, RequestTable.KIND_AMEND, c.orderId, reason.code());
        }
    }

    /** QuarantineOrder (74). Contract §3.5 (lifecycle C14). */
    public void applyQuarantine(final long correlationId, final long orderId, final long timestamp) {
        if (ledger.refuseUnconfigured() || ledger.refusedByHold(T_QUARANTINE, correlationId, timestamp)) {
            return;
        }
        ledger.observeLogTime(timestamp);
        final long now = ledger.getLastLogTime();
        final CoreEventSink sink = ledger.eventSink();
        final CoreOrder o = orders.get(orderId);
        if (o == null) {
            sink.onAdminAck(correlationId, T_QUARANTINE, AdminResult.REJECTED, CoreRejectReason.UNKNOWN_ORDER.code(), 0L);
            return;
        }
        if (o.has(CoreOrder.F_QUARANTINED)) {
            sink.onAdminAck(correlationId, T_QUARANTINE, AdminResult.DUPLICATE, 0, 0L);
            return;
        }
        quarantinedLive++;
        o.set(CoreOrder.F_QUARANTINED);
        o.updatedAtUs = now;
        if (o.status == ST_PENDING_TRIGGER) {
            triggers.remove(o); // a quarantined armed order never fires
        }
        waitingIcebergs.remove(orderId); // nor does a quarantined iceberg get a next slice
        sink.onAdminAck(correlationId, T_QUARANTINE, AdminResult.ACCEPTED, 0, 0L);
        emitEvent(o, EventKind.QUARANTINED, CoreRejectReason.NONE, 0L, 0L, 0L, now);
    }

    /** What a quarantine exit did: the {@code result} label of {@code core_quarantine_exits_total}. */
    public enum ExitResult {
        /** The cancel went to the ME in this apply. */
        SENT,
        /** A CREATE or AMEND is in flight and the cancel goes out when the ME answers it, or the end waits for a start check. */
        WAITING,
        /** The order ended in this apply. */
        ENDED,
        /** Nothing new: a repeated request, or a cancel already on its way. */
        DUPLICATE,
        /** Refused; nothing changed. */
        REFUSED
    }

    /** The answer to a quarantine exit; {@code reason} is NONE unless it was refused. */
    public record ExitAnswer(ExitResult result, CoreRejectReason reason) { }

    /**
     * CancelOrder (51) from an ADMIN session: the operator's exit from a quarantine. The order is cancelled at the ME and
     * the ME's terminal releases the hold; nothing is released here while the order may still trade. It stays
     * quarantined until it ends, so an ME refusal leaves it visible and the next exit is accepted. Only an order that
     * cannot trade ({@link #cannotTrade}) ends in this apply, or after the opening while {@link #endsWait}: the ME has
     * nothing of it to cancel.
     */
    public ExitAnswer applyQuarantineExit(final CancelOrderCommand c, final long timestamp) {
        if (ledger.refuseUnconfigured()) {
            return new ExitAnswer(ExitResult.REFUSED, CoreRejectReason.GATE_CLOSED);
        }
        c.admin = false;
        final ExitAnswer answer = quarantineExitBody(c, timestamp);
        quarantineExits[answer.result().ordinal()]++;
        endApply();
        return answer;
    }

    private ExitAnswer quarantineExitBody(final CancelOrderCommand c, final long timestamp) {
        ledger.observeLogTime(timestamp);
        final long now = ledger.getLastLogTime();
        if (c.requestIdHigh == 0 && c.requestIdLow == 0) {
            return refuseExit(c, CoreRejectReason.MISSING_REQUEST_ID, now);
        }
        if (c.userId <= 0 || c.orderId <= 0 || c.origClientOrderIdHigh != 0 || c.origClientOrderIdLow != 0) {
            return refuseExit(c, CoreRejectReason.INVALID, now);
        }
        final RequestTable.Entry seen = decided(c.userId, c.requestIdHigh, c.requestIdLow);
        if (seen != null) {
            if (!seen.matches(RequestTable.KIND_QUARANTINE_EXIT, c.fingerprint())) {
                return refuseExit(c, CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, now);
            }
            final CoreOrder live = orders.get(c.orderId);
            ackExit(c, live, live, true, now);
            return new ExitAnswer(ExitResult.DUPLICATE, CoreRejectReason.NONE);
        }
        final CoreRejectReason heldBack = ledger.orderRefusal();
        if (heldBack != null) {
            return refuseExit(c, heldBack, now);
        }
        final CoreOrder o = orders.get(c.orderId);
        if (o == null) {
            return refuseExit(c, CoreRejectReason.UNKNOWN_ORDER, now);
        }
        if (o.userId != c.userId) {
            return refuseExit(c, CoreRejectReason.NOT_OWNER, now);
        }
        if (!o.has(CoreOrder.F_QUARANTINED)) {
            return refuseExit(c, CoreRejectReason.NOT_OPEN, now);
        }
        final boolean inFlight = o.has(CoreOrder.F_DISPATCH_PENDING);
        if (o.has(CoreOrder.F_EXIT_WAITING) || (inFlight && o.pendingKind == CoreOrder.PK_CANCEL)) {
            ackExit(c, o, o, true, now);
            return new ExitAnswer(ExitResult.DUPLICATE, CoreRejectReason.NONE);
        }
        final boolean stuck = cannotTrade(o);
        final boolean ends = stuck && !endsWait();
        if (!stuck && !inFlight && o.currentLegId == 0) {
            return refuseExit(c, CoreRejectReason.ME_UNKNOWN_LEG, now); // a leg may rest, and core has no id to cancel it by
        }
        if (noRoomFor(true)) {
            return refuseExit(c, CoreRejectReason.TOO_MANY_PENDING_REQUESTS, now);
        }
        o.set(CoreOrder.F_CANCEL_PENDING);
        o.updatedAtUs = now;
        remember(c.userId, c.requestIdHigh, c.requestIdLow, c.fingerprint(), now, RequestTable.KIND_QUARANTINE_EXIT, c.orderId, 0);
        ackExit(c, ends ? null : o, o, false, now);
        if (ends) {
            endCancelled(o, now);
            return new ExitAnswer(ExitResult.ENDED, CoreRejectReason.NONE);
        }
        o.set(CoreOrder.F_EXIT_ASKED);
        if (stuck) {
            hold(o);
            return new ExitAnswer(ExitResult.WAITING, CoreRejectReason.NONE);
        }
        if (inFlight) {
            o.set(CoreOrder.F_EXIT_WAITING); // sent by afterAck or afterWindow
            return new ExitAnswer(ExitResult.WAITING, CoreRejectReason.NONE);
        }
        mintCancel(o, now);
        return new ExitAnswer(ExitResult.SENT, CoreRejectReason.NONE);
    }

    /**
     * The two states of a live order with no leg at the ME and no command on its way there: armed, so it never reached the
     * ME, or an iceberg whose slice is filled while no next one was sent (quarantined, or its market is not working). A
     * command in flight, or a create the ME answered
     * with CONFLICT, may have left a leg core does not know, so neither is one of them.
     */
    private static boolean cannotTrade(final CoreOrder o) {
        if (o.has(CoreOrder.F_DISPATCH_PENDING)) {
            return false;
        }
        return o.status == ST_PENDING_TRIGGER
                || (o.orderType == TYPE_ICEBERG && o.sliceRemainingQty == 0 && o.hiddenQty > 0);
    }

    /** The answer to an accepted exit. The quantities are {@code after}'s, 0 when the order is gone or ends in this apply. */
    private void ackExit(final CancelOrderCommand c, final CoreOrder after, final CoreOrder live, final boolean duplicate,
                         final long now) {
        ledger.eventSink().onOrderAck(c.correlationId, c.requestIdHigh, c.requestIdLow, c.orderId, c.userId,
                live == null ? 0 : live.marketId, OrderStatus.PENDING_CANCEL, duplicate,
                live == null ? 0 : live.holdAssetId, live == null ? 0L : live.holdAmount, now, live == null ? 0L : live.eventSeq,
                filledOf(after), remainingOf(after), cumQuoteOf(after));
    }

    private ExitAnswer refuseExit(final CancelOrderCommand c, final CoreRejectReason reason, final long now) {
        rejectCancel(ledger.eventSink(), c, c.orderId, reason, now);
        return new ExitAnswer(ExitResult.REFUSED, reason);
    }

    /** RequestOrderSnapshot (53), ORIGIN-only reply. Contract §3.6. */
    public void applyRequestOrderSnapshot(final long correlationId, final long userId, final long fromOrderId,
                                          final boolean allUsersAllowed) {
        final CoreEventSink sink = ledger.eventSink();
        if (userId == 0 && !allUsersAllowed) {
            sink.onOrderReject(correlationId, 0L, 0L, userId, 0L, 0, T_ORDER_SNAPSHOT, CoreRejectReason.INVALID, 255, 0L,
                    ledger.getLastLogTime());
            return;
        }
        final int found = orders.above(userId, fromOrderId, snapshotPage);
        final int n = Math.min(found, ORDER_SNAPSHOT_PAGE);
        if (n > 0) {
            sink.onOrderSnapshotBatch(correlationId, snapshotPage, n);
        }
        sink.onOrderSnapshotEnd(correlationId, n, found > n ? snapshotPage[n - 1].orderId() : 0L, ledger.getLogPosition());
        Arrays.fill(snapshotPage, 0, found, null);
    }

    /**
     * RequestOrderEvents (54), ORIGIN-only reply (every behaviour): the retained events above {@code fromEventSeq}, in
     * order, then the terminator. {@code maxEvents < 0}: OrderReject INVALID naming 54; {@code 0}: the head probe (the
     * terminator alone, no ring visit); {@code 1..4096} a page (above 4096 clamped). When the first event asked for has
     * left the ring the reply is the terminator alone, whose {@code firstAvailableSeq} says so: never a partial reply
     * with a silent hole. Read-only: no state changes, no endApply, no BROADCAST.
     */
    public void applyRequestOrderEvents(final long correlationId, final long fromEventSeq, final int maxEvents) {
        final CoreEventSink sink = ledger.eventSink();
        if (maxEvents < 0) {
            sink.onOrderReject(correlationId, 0L, 0L, 0L, 0L, 0, T_ORDER_EVENTS, CoreRejectReason.INVALID, 255, maxEvents,
                    ledger.getLastLogTime());
            return;
        }
        final long lastSeq = ledger.getEventSeq();
        final long firstAvailable = lastSeq - eventRing.count() + 1;
        if (maxEvents == 0 || fromEventSeq < firstAvailable - 1 || fromEventSeq >= lastSeq) {
            // head probe, overrun (the ring no longer holds fromEventSeq + 1), or nothing newer than the cursor
            sink.onOrderEventsEnd(correlationId, 0, firstAvailable, lastSeq, fromEventSeq, ledger.recordedGenesisId());
            return;
        }
        final int n = (int) Math.min(Math.min(maxEvents, ORDER_EVENTS_CAP), lastSeq - fromEventSeq);
        sink.onOrderEventsPage(correlationId, eventRing, fromEventSeq + 1, n);
        sink.onOrderEventsEnd(correlationId, n, firstAvailable, lastSeq, fromEventSeq + n, ledger.recordedGenesisId());
    }

    /** The replay ring (snapshot section, limits apply, tests). */
    public OrderEventRing eventRing() {
        return eventRing;
    }

    /**
     * RequestPendingDispatch (65), ORIGIN-only reply (every behaviour). {@code maxEntries < 0}: OrderReject
     * INVALID naming 65; {@code 0}: the head probe ({@code PendingDispatchEnd{0, dispatchSeq}}, no index visit); {@code 1..4096}
     * a page (above 4096 clamped). The page walks the index from the first seq above {@code fromDispatchSeq}: O(log n + k +
     * dead-in-range), zero allocation. While the gate has CANCELS_ONLY no create and no amend is in it, and one that the match
     * engine was told to forget never is again. A sealed exchange gives nothing at all: its answer is the end alone, with the
     * head, so a forwarder is up to date and does not ask in a loop. Every reply entry equals its minted MeDispatch field for field. Read-only: no
     * endApply, no mint, no BROADCAST.
     */
    public void applyRequestPendingDispatch(final long correlationId, final long fromDispatchSeq, final int maxEntries) {
        final CoreEventSink sink = ledger.eventSink();
        pendingReplyVisited = 0;
        if (maxEntries < 0) {
            sink.onOrderReject(correlationId, 0L, 0L, 0L, 0L, 0, T_PENDING_DISPATCH, CoreRejectReason.INVALID, 255, maxEntries,
                    ledger.getLastLogTime());
            return;
        }
        if (maxEntries == 0 || ledger.hold().sealed()) {
            sink.onPendingDispatchEnd(correlationId, 0, ledger.getDispatchSeq());
            return;
        }
        final int max = Math.min(maxEntries, PENDING_DISPATCH_CAP);
        final boolean cancelsOnly = cancelsOnly();
        int count = 0;
        long visited = 0;
        for (int slot = index.firstSlotAfter(fromDispatchSeq); slot < index.end() && count < max; slot = index.nextSlot(slot)) {
            visited++;
            if (index.isDead(slot)) {
                continue;
            }
            final long seq = index.seqAt(slot);
            final long h = index.refAt(slot);
            switch (index.tagAt(slot)) {
                case PendingDispatchIndex.TAG_TRADING: {
                    final CoreOrder o = orders.get(h);
                    if (o == null || o.pendingDispatchSeq != seq) {
                        throw new IllegalStateException("pending-dispatch index names seq " + seq + " for order " + h
                                + " but the record says " + (o == null ? "dead" : String.valueOf(o.pendingDispatchSeq)));
                    }
                    if ((cancelsOnly && o.pendingKind != CoreOrder.PK_CANCEL) || forgetting(o)) {
                        continue; // it keeps its place: a forwarder that asks from 0 after the opening gets it
                    }
                    rules.apply(o.mintBehaviour).trading(sink, true, o, time());
                    break;
                }
                case PendingDispatchIndex.TAG_RELEASE: {
                    final ReleaseBacklog.Entry b = backlog.get(h);
                    rules.apply(b.mintBehaviour).release(sink, true, b);
                    break;
                }
                default: {
                    final ReleaseBacklog.Entry b = backlog.get(h);
                    rules.apply(b.mintBehaviour).orphanCancel(sink, true, b);
                    break;
                }
            }
            count++;
        }
        pendingReplyVisited = visited;
        sink.onPendingDispatchEnd(correlationId, count, ledger.getDispatchSeq());
    }

    static ReleaseScope scopeOf(final int scope) {
        return scope == ReleaseBacklog.SCOPE_ORDER ? ReleaseScope.ORDER : ReleaseScope.UP_TO;
    }

    public long invalidTickCount() { return invalidTickCount; }
    public long triggeredCount() { return triggeredCount; }
    public long reopenedCount() { return reopenedCount; }
    public int breakerGauge(final int marketId) { return breakerGauge[marketId]; }
    public int gateReasonsGauge(final int marketId) { return gateReasonsGauge[marketId]; }
    public int stopsWaitGauge(final int marketId) { return stopsWaitGauge[marketId]; }
    public int waitingIcebergCount() { return waitingIcebergs.size(); }
    public long sliceCount() { return sliceCount; }
    public int armedStopCount(final int marketId) { return triggers.stopCount(marketId); }
    public int armedTrailingCount(final int marketId) { return triggers.trailingCount(marketId); }
    public long staleTerminalCount() { return staleTerminalCount; }
    public long staleOutcomeCount() { return staleOutcomeCount; }
    public long redundantOutcomeCount() { return redundantOutcomeCount; }
    public long implicitAckCount() { return implicitAckCount; }
    public long conflictCount() { return conflictCount; }
    public long cancelRefusedCount() { return cancelRefusedCount; }
    public long replaceSlowCount() { return replaceSlowCount; }
    public long tradeGapCount() { return tradeGapCount; }
    /** Trades refused because binding row B{@code row} (1..10) failed for a side or the trade. */
    public long tradeUnboundCount(final int row) { return tradeUnboundCount[row]; }
    public long orderFaultCount() { return orderFaultCount; }

    // ---------------------------------------------------------------- money requestIds (Deposit/Withdraw)

    /** Fingerprint of a money command for replay detection. */
    public static long moneyFingerprint(final long userId, final int assetId, final long amount) {
        long h = 0x4d6f6e6579L;
        h = CreateOrderCommand.mix(h, userId);
        h = CreateOrderCommand.mix(h, assetId);
        h = CreateOrderCommand.mix(h, amount);
        return h;
    }

    /** Remember an accepted money command under its requestId, for the time of money requests. */
    public void rememberMoney(final long userId, final long high, final long low, final long fingerprint, final int kind,
                              final long amount, final long now) {
        remember(userId, high, low, fingerprint, now, kind, amount, 0);
    }

    // ---------------------------------------------------------------- restore

    /** Restore one record (section 2) and rebuild its indexes and GTD deadline. */
    public void restoreOrder(final CoreOrder o) {
        orders.add(o);
        if (o.expiresAtUs > 0 && !o.isTerminal() && !o.has(CoreOrder.F_EXPIRY_REQUESTED)) {
            ledger.deadlines().add(o.expiresAtUs, o.orderId, DeadlineIndex.KIND_GTD);
        }
        if (o.replaceDeadlineUs > 0 && o.has(CoreOrder.F_REPLACE_PENDING)) {
            ledger.deadlines().add(o.replaceDeadlineUs, o.orderId, DeadlineIndex.KIND_REPLACE);
        }
        if (o.status == ST_PENDING_TRIGGER && (!o.has(CoreOrder.F_QUARANTINED) || isHeld(o))) {
            triggers.add(o); // derived from the record
        }
    }

    /** Restore one request row (section 6) and its TTL deadline. */
    public void restoreRequest(final RequestTable.Entry e) {
        requests.restore(e);
        ledger.deadlines().add(e.expiresAtUs, e.requestSeq, DeadlineIndex.KIND_REQUEST_TTL);
    }

    // ---------------------------------------------------------------- reads

    public OrderStore orders() { return orders; }

    /**
     * The order side of {@link CoreEngine#virginBreach}: why this engine holds something only a money or order command
     * can leave behind, or null.
     */
    public String virginBreach() {
        if (orders.size() != 0) {
            return orders.size() + " order(s)";
        }
        if (requests.size() != 0 || requests.nextRequestSeq() != 1L) {
            return requests.size() + " remembered request(s), nextRequestSeq " + requests.nextRequestSeq();
        }
        if (!users.isEmpty()) {
            return users.size() + " user risk record(s)";
        }
        for (int m = 0; m < markets.length; m++) {
            final MarketRisk r = markets[m];
            final MarketRisk g = new MarketRisk(m);
            if (r.configVersion != 0L || r.breakerTripped() || r.stopsWait || r.stopsWaitTradeId != g.stopsWaitTradeId
                    || r.lastTradePrice != 0L || r.lastTradeId != 0L || r.lastTradeTime != 0L || !r.reference.untouched() || r.bestBid != 0L
                    || r.bestAsk != 0L || r.bookVersion != 0L || r.lastTickTs != 0L
                    || !r.sameConfig(g.minQuantity, g.maxQuantity, g.minNotional, g.maxNotional, g.priceCollarBps,
                            g.maxOrdersPerSec, g.maxOrdersPerMin, g.maxOpenOrders, g.maxPositionPerMarket, g.marketBuySlippageBps)) {
                return "market " + m + " risk state (configVersion " + r.configVersion + ", halted by " + r.haltedBy
                        + ", stopsWait " + r.stopsWait + "/" + r.stopsWaitTradeId + ", bookVersion " + r.bookVersion
                        + ", lastTradeId " + r.lastTradeId + ")";
            }
        }
        if (eventRing.count() != 0) {
            return eventRing.count() + " order event(s) in the replay ring";
        }
        if (backlog.size() != 0 || meLedgerSize != 0L || capacityHigh) {
            return "ME link (backlog " + backlog.size() + ", ledgerSize " + meLedgerSize + ", capacityHigh " + capacityHigh + ")";
        }
        return null;
    }
    public RequestTable requests() { return requests; }
    public MarketRisk market(final int marketId) { return markets[marketId]; }
    public UserRisk user(final long userId) { return users.get(userId); }

    private int catalogSlots() { return ledger.coreConfig().marketSlots(); }

    public UserRisk userOrCreate(final long userId) {
        UserRisk u = users.get(userId);
        if (u == null) {
            u = new UserRisk(userId, catalogSlots);
            users.put(userId, u);
        }
        return u;
    }

    public int userCount() { return users.size(); }

    /** Visit users in ascending userId (canonical). Not reentrant. */
    public void forEachUserByUserId(final Consumer<UserRisk> visitor) {
        int n = 0;
        if (userScratch.length < users.size()) {
            userScratch = new long[Math.max(users.size(), userScratch.length * 2)];
        }
        for (final UserRisk u : users.values()) {
            userScratch[n++] = u.userId;
        }
        Arrays.sort(userScratch, 0, n);
        for (int i = 0; i < n; i++) {
            visitor.accept(users.get(userScratch[i]));
        }
    }

    public long acceptedCount() { return acceptedCount; }
    public long rejectedCount() { return rejectedCount; }
    public long cancelledCount() { return cancelledCount; }
    public long staleTicks() { return staleTicks; }
    public long tickAppliedCount() { return tickAppliedCount; }
}
