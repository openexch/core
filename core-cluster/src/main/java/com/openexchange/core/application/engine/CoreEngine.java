// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.hold.ExchangeHold;
import com.openexchange.core.application.engine.hold.HoldRules;
import com.openexchange.core.application.engine.order.AccountTable;
import com.openexchange.core.application.engine.order.CatalogAddition;
import com.openexchange.core.application.engine.order.CoreMetricsView;
import com.openexchange.core.application.engine.order.MeOutcomeView;
import com.openexchange.core.application.engine.order.MeReleaseView;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.session.SessionAuthority;
import com.openexchange.core.application.engine.session.SessionRegistry;
import com.openexchange.core.application.engine.startcheck.StartCheck;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.CoreBehindCause;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.AccountLock;
import com.openexchange.core.domain.LedgerChanges;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.ExchangeHoldView;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.commands.AddMarketCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.HaltState;
import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.domain.SettlementService;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.domain.commands.SettleCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.Logger;
import com.openexchange.cluster.time.ClusterTime;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * Application-layer orchestrator for the core: the deterministic state machine that turns a
 * money command into aggregate mutations and emits the resulting events through the
 * {@link CoreEventSink} port. Deliberately <b>thin</b>: it routes, but every money rule lives in the
 * {@code domain} layer ({@link Account}, {@link SettlementService}). Single-threaded; no allocation on
 * the steady-state hot path (accounts and holds are created once and reused).
 *
 * <p>It owns the two engine-global scalars that are not per-account state:</p>
 * <ul>
 *   <li>{@code lastAppliedTradeId}: the last applied tradeId. The matching engine's tradeId is dense on
 *       the journal, so the trade apply admits exactly {@code lastAppliedTradeId + 1} and refuses a
 *       duplicate or a gap (TRADE_GAP).</li>
 *   <li>{@code consumePosition} — how far into the matching engine's recorded trade stream this state
 *       reflects. Snapshotted atomically with balances so recovery has no skew. Inert until Phase 1.</li>
 *   <li>{@code journalSeq}: the money journal's dense sequence (last assigned; 0 = nothing journaled).
 *       Advances only while journaling is armed (CMD_SET_MONEY_JOURNAL), one per emitted record,
 *       and is snapshotted with the balances so a restart resumes the sequence without gaps or reuse.
 *       Because it is replicated state, its gate travels through the log rather than a node's
 *       environment: replicas cannot disagree about whether it advances, and a replayed log advances
 *       it exactly where the original did.</li>
 * </ul>
 */
public final class CoreEngine {

    public static final int CMD_DEPOSIT = 0;
    public static final int CMD_WITHDRAW = 1;
    public static final int CMD_SET_MONEY_JOURNAL = 6;

    private static final Logger LOG = Logger.getLogger(CoreEngine.class);

    /**
     * The unit of cluster time every duration compared with log time converts into: the rate windows, the request
     * TTL, the replace window and a client's GTD instant all go through it. Bound once, never from the environment:
     * at construction for an engine of a stated unit (tests, tools), or by the applier from the unit the LOG reports
     * ({@code cluster.timeUnit()} after a snapshot load, or the first term event). Not replicated state and not
     * snapshotted: the log's unit selects it. Volatile for the metrics thread; the order engine keeps its own copy.
     */
    private volatile ClusterTime clusterTime;

    private final AccountTable accounts = new AccountTable();
    private final LedgerChanges ledgerChanges = new LedgerChanges();
    private final AccountOrder accountOrder = new AccountOrder();
    private final LedgerPages ledgerPages = new LedgerPages(this, accountOrder, ledgerChanges);
    /** The free holds of all accounts. */
    private final com.openexchange.core.domain.HoldPool holdPool = new com.openexchange.core.domain.HoldPool();
    private final SettlementService settlement = new SettlementService();
    private CoreEventSink sink;
    private java.util.function.IntFunction<? extends CoreEventSink> eventSinks;

    private long lastAppliedTradeId = 0L;
    private long consumePosition = 0L;
    /** Settle legs that could not draw fully from their hold (SettleFault emitted). Alarm target. */
    private long settleFaultCount = 0L;
    /** Holds exhausted by a settle (remaining hit 0) and reaped at settle time — never tombstoned. */
    private long exhaustedHoldsReaped = 0L;
    /** Feed settles refused before any mutation (SettleRejected emitted). Alarm target. */
    private long settleRejectCount = 0L;

    // ---- replicated v4 scalars and the derived deadline index ----
    /**
     * Monotone log time: {@code max(timestamp, previous)} over every applied entry (risk spec rule). The
     * cluster timestamp is written by the leader and is not assumed never to step backwards across a
     * leadership change; every window, GTD sweep and TTL compares against THIS value, so a backwards
     * step can only delay a deadline, never grant one twice. Snapshotted.
     */
    private long lastLogTime = 0L;
    /** Replicated dense order id counter (mints from it; 0 until then). Snapshotted. */
    private long nextOrderId = 0L;
    /** OrderEvent dense sequence. Snapshotted. */
    private long eventSeq = 0L;
    /** MeDispatch dense sequence. Snapshotted. */
    private long dispatchSeq = 0L;
    /**
     * The ONE deadline index (K3-D). DERIVED: rebuilt on restore from the records that own the deadlines
     * (GTD orders, replace windows, requestId TTLs land later), never serialized. The service arms the
     * single sweep timer while it is non-empty; {@link #sweep} pops what is due.
     */
    private final DeadlineIndex deadlines = new DeadlineIndex();
    /** Every live session's authority; replicated-derived, snapshotted (section 9). */
    private final SessionRegistry sessions = new SessionRegistry();
    private final com.openexchange.core.application.engine.config.CoreConfigStateMachine coreConfig =
            new com.openexchange.core.application.engine.config.CoreConfigStateMachine();
    /** The replicated order-entry gate; snapshotted (section 5). */
    private final OrderEntryGate gate = new OrderEntryGate(coreConfig);
    /** Order lifecycle, risk and the requestId table (sections 2, 3, 4, 6). */
    private final OrderEngine orders = new OrderEngine(this);
    /** The outside price of each market: received, checked, stored and shown; it decides nothing. */
    private final com.openexchange.core.application.engine.order.ReferencePrices referencePrices =
            new com.openexchange.core.application.engine.order.ReferencePrices(this);
    /** The replicated limits record: request TTL, per-user request cap, order-event ring capacity. Snapshotted. */
    private final com.openexchange.core.application.engine.config.CoreLimits limits =
            new com.openexchange.core.application.engine.config.CoreLimits();
    private final com.openexchange.core.application.engine.config.LimitRefusals limitRefusals =
            new com.openexchange.core.application.engine.config.LimitRefusals();
    /** Commands refused for session authority (class, scope, registration). Alarm target, not snapshotted. */
    private long unauthorisedCount = 0L;
    /** The log position of the entry being applied; set by the service, carried on control egress. Transient. */
    private long logPosition = 0L;

    // Money journal (dark by default): a dead, perfectly-predicted branch per applied command when
    // off; when armed, every APPLIED movement is emitted through the port with a dense journalSeq.
    //
    // The two halves are deliberately separate. `journalEnabled` is REPLICATED state, flipped only by
    // CMD_SET_MONEY_JOURNAL arriving through the log and carried in the snapshot, because it gates
    // journalSeq, which is itself replicated. `journal` is the NODE-LOCAL sink: where this particular
    // node writes its records. A node whose sink is a no-op still advances journalSeq when the log says
    // journaling is on — it just writes nothing — so a node that cannot journal falls behind on records
    // without ever diverging on state.
    private MoneyJournalSink journal = MoneyJournalSink.NO_OP;
    /** The order journal port: node-local transport, every event on every member (never decides state). */
    private com.openexchange.core.domain.OrderJournalSink orderJournal = com.openexchange.core.domain.OrderJournalSink.NO_OP;
    /** The journal writers by schema version; {@link #selectWriters} picks. */
    private java.util.function.IntFunction<? extends com.openexchange.core.domain.OrderJournalSink> orderJournals =
            version -> com.openexchange.core.domain.OrderJournalSink.NO_OP;
    private java.util.function.IntFunction<? extends MoneyJournalSink> moneyJournals = version -> MoneyJournalSink.NO_OP;
    private boolean journalEnabled = false;
    /**
     * A record carries the monotone log time, so the record times never fall along the sequence: the start check asks the
     * money database for the highest sequence from before a point in time, and a leader whose clock is behind must not
     * make a later record look older.
     */
    private long journalSeq = 0L;
    // Opening-balance epoch rows (userId, assetId, available+locked total), captured from PRE-event
    // state on the first journaled apply while journalSeq == 0 and emitted only if that apply
    // succeeds. Used at most once per engine life; allocation here is off the steady-state path.
    private final ArrayList<long[]> epochScratch = new ArrayList<>();

    /** An engine of the stated cluster time unit (tests and tools; there is no default unit). */
    public CoreEngine(final ClusterTime clusterTime) {
        bindClusterTime(java.util.Objects.requireNonNull(clusterTime, "clusterTime"));
    }

    private CoreEngine() {
    }

    /**
     * An engine whose cluster time unit the log binds later ({@link #bindClusterTime}): the applier's, which exists
     * before the unit is known. Every conversion refuses by name until then.
     */
    public static CoreEngine unitFromTheLog() {
        return new CoreEngine();
    }

    /**
     * Binds the unit, once. The same unit again is a no-op (every term event re-checks it); another unit throws
     * {@code [CLUSTER-TIME] log unit X != bound Y}: a log carries one unit for its whole life (Aeron refuses a member
     * of another unit, and a snapshot of another unit).
     */
    public void bindClusterTime(final ClusterTime time) {
        java.util.Objects.requireNonNull(time, "time");
        final ClusterTime bound = clusterTime;
        if (bound != null) {
            if (bound.unit() != time.unit()) {
                throw new IllegalStateException("[CLUSTER-TIME] log unit " + time.unit() + " != bound " + bound.unit());
            }
            return;
        }
        orders.bindClusterTime(time);
        clusterTime = time;
    }

    public com.openexchange.core.application.engine.order.ReferencePrices referencePrices() {
        return referencePrices;
    }

    /** The bound cluster time; null before the bind. */
    public ClusterTime clusterTime() {
        return clusterTime;
    }

    /** One sink for every version (tests, tools and the silent sink of a replayer). */
    public void setEventSink(CoreEventSink sink) {
        setEventSinks(version -> sink);
    }

    /** The egress writers by money schema version: the one of the recorded behaviour writes every frame. */
    public void setEventSinks(final java.util.function.IntFunction<? extends CoreEventSink> byVersion) {
        this.eventSinks = byVersion;
        selectWriters();
    }

    /**
     * Take the writers of the recorded behaviour's versions (before a config: the oldest one's). Runs when a writer set is
     * wired and whenever the recorded behaviour changes, a restore included, before anything of that behaviour is
     * written; so a frame or a record never carries the version of the build that happened to write it.
     */
    private void selectWriters() {
        final com.openexchange.core.application.engine.config.BehaviourTable.Row v = coreConfig.versions();
        sink = eventSinks == null ? null : eventSinks.apply(v.moneyEgress());
        orderJournal = orderJournals.apply(v.orderJournal());
        journal = moneyJournals.apply(v.moneyJournal());
    }

    /** Restore: install the image's config and take its behaviour's writers. */
    public void restoreCoreConfig(final com.openexchange.core.domain.commands.CoreConfigCommand config) {
        coreConfig.restore(config);
        if (coreConfig.crossCheck() == null) { // else the caller's cross-check stops this node
            selectWriters();
        }
    }

    /** Node-local: told after each accepted config command (never replicated state; NONE by default). */
    private com.openexchange.core.domain.ConfigAppliedListener configAppliedListener =
            com.openexchange.core.domain.ConfigAppliedListener.NONE;

    public void setConfigAppliedListener(final com.openexchange.core.domain.ConfigAppliedListener listener) {
        this.configAppliedListener = listener == null ? com.openexchange.core.domain.ConfigAppliedListener.NONE : listener;
    }

    /**
     * The recorded config changed at the current entry (an accepted CoreConfig, CoreLimitsSet or RiskConfigSet): tell
     * the node-local listener, with this entry's position and timestamp. Reads only; called after the change.
     */
    public void configApplied(final long timestamp) {
        try {
            configAppliedListener.onConfigApplied(configReport, logPosition, timestamp);
        } catch (final Throwable t) {
            // node-local: a listener fault never fails an apply; counted and logged, nothing replicated changes
            configAppliedListenerFailures++;
            LOG.warn("config-applied listener failed at logPosition=%d: %s", logPosition, t);
        }
    }

    /** Listener calls that threw (node-local; the apply went on). */
    private volatile long configAppliedListenerFailures; // apply thread writes, the metrics thread reads

    public long configAppliedListenerFailures() {
        return configAppliedListenerFailures;
    }

    /** A live read-only view of the recorded config (the one RequestCoreConfig answers from). */
    public com.openexchange.core.domain.CoreConfigReportView configReport() {
        return configReport;
    }

    /**
     * Wire this node's journal sink — where its records are written. Node-local: it does NOT decide
     * whether journaling happens, which is replicated state driven by {@link #CMD_SET_MONEY_JOURNAL}.
     * Safe to call at any time and on every node regardless of the cluster's journal setting.
     */
    /** Wire the order journal (before launch on every member; there is no arming command, the journal is always on). */
    public void setOrderJournalSink(final com.openexchange.core.domain.OrderJournalSink sink) {
        setOrderJournalSinks(version -> sink == null ? com.openexchange.core.domain.OrderJournalSink.NO_OP : sink);
    }

    /** The order journal writers by schema version. */
    public void setOrderJournalSinks(
            final java.util.function.IntFunction<? extends com.openexchange.core.domain.OrderJournalSink> byVersion) {
        this.orderJournals = byVersion;
        selectWriters();
    }

    public com.openexchange.core.domain.OrderJournalSink orderJournal() {
        return orderJournal;
    }

    /** The money journal sink the engine writes to ({@link MoneyJournalSink#NO_OP} until one is set). */
    public MoneyJournalSink moneyJournal() {
        return journal;
    }

    public void setMoneyJournalSink(MoneyJournalSink journalSink) {
        setMoneyJournalSinks(version -> journalSink == null ? MoneyJournalSink.NO_OP : journalSink);
    }

    /** The money journal writers by schema version. */
    public void setMoneyJournalSinks(final java.util.function.IntFunction<? extends MoneyJournalSink> byVersion) {
        this.moneyJournals = byVersion;
        selectWriters();
    }

    /** Whether the cluster's money journal is armed (replicated; snapshotted). */
    public boolean isMoneyJournalEnabled() {
        return journalEnabled;
    }

    /** Restore the journal setting from a snapshot (recovery only). */
    public void setMoneyJournalEnabled(boolean enabled) {
        this.journalEnabled = enabled;
    }

    /**
     * Apply one command deterministically. {@code timestamp} is the cluster's deterministic log
     * timestamp (cluster units, microseconds): journaled movements carry it as {@code clusterTimeUs}; Phase 0 balance egress
     * stays logical (does not carry it), so egress output is trivially wall-clock independent.
     */
    public void applyCommand(int type, Object command, long timestamp) {
        observeLogTime(timestamp);
        // Every money command needs a recorded CoreConfig; arming the money journal moves nothing and is allowed
        // before it (the genesis arms the journal first)
        if (type != CMD_SET_MONEY_JOURNAL && refuseUnconfigured()) {
            return;
        }
        switch (type) {
            case CMD_DEPOSIT:         applyDeposit((DepositCommand) command, timestamp); break;
            case CMD_WITHDRAW:        applyWithdraw((WithdrawCommand) command, timestamp); break;
            case CMD_SET_MONEY_JOURNAL: applySetMoneyJournal((SetMoneyJournalCommand) command, timestamp); break;
            default: throw new IllegalArgumentException("unknown command type " + type);
        }
    }

    private void applyDeposit(DepositCommand c, long timestamp) {
        // Validate, THEN mutate: a rejected command creates no account. Everything that can
        // refuse a deposit on a NEW account is decidable before the account exists (a fresh account's
        // headroom is Long.MAX_VALUE, so only the amount and the asset can reject it).
        if (!coreConfig.validAsset(c.getAssetId())) {
            return; // the demuxer already counted and refused this; defensive only
        }
        if (c.getUserId() <= 0) {
            // Users are positive everywhere else in the core (orders, trades): a balance here could never be used.
            // RejectReason has no value for a bad user, so the refusal is the ORIGIN OrderReject naming the template.
            rejectUnauthorised(com.openexchange.core.infrastructure.generated.DepositDecoder.TEMPLATE_ID, c.getCorrelationId(),
                    c.getUserId(), CoreRejectReason.INVALID, c.getUserId());
            return; // no account, no remembered request, no journal record
        }
        if (limits.maxUsers() == 0 && hold.open()) {
            // no CoreLimitsSet yet, so nothing bounds the users: the sender keeps the money and sends the same request again
            // (nothing can have been decided yet, so a held or sealed exchange answers for itself below)
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), RejectReason.LIMITS_MISSING);
            return;
        }
        final long fingerprint = OrderEngine.moneyFingerprint(c.getUserId(), c.getAssetId(), c.getAmount());
        if (c.hasRequestId()) {
            final var seen = orders.decided(c.getUserId(), c.getRequestIdHigh(), c.getRequestIdLow());
            if (seen != null) {
                if (!seen.matches(RequestTable.KIND_DEPOSIT, fingerprint)) {
                    sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                            c.getAssetId(), c.getAmount(), RejectReason.REQUEST_ID_MISMATCH);
                    return;
                }
                final Account existing = accounts.get(c.getUserId());
                sink.onDepositAck(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                        existing == null ? 0L : existing.available(c.getAssetId()), true);
                return;
            }
        }
        if (!hold.open()) {
            hold.countRefused();
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), heldMoneyReason());
            return; // nothing is remembered: the same request may be sent again after the hold
        }
        final RejectReason wait = startCheck.depositWait();
        if (wait != null) { // as above: after the stored decision, and nothing is booked, numbered or remembered
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), wait);
            return;
        }
        if (c.getAmount() <= 0) {
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), RejectReason.INVALID_AMOUNT);
            return; // no money effect, no account
        }
        final Account known = accounts.get(c.getUserId());
        if (known != null && c.getAmount() > known.headroom(c.getAssetId())) {
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), RejectReason.BALANCE_OVERFLOW);
            return;
        }
        if (known == null && accounts.size() >= limits.maxUsers()) {
            // The first deposit of a new user at maxUsers. Nothing is booked or remembered: the money stays with the sender of
            // the request, which holds it and sends the same request again
            limitRefusals.user(timestamp);
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), RejectReason.TOO_MANY_USERS);
            return;
        }
        if (c.hasRequestId() && orders.noRoomFor(true)) { // it could not be answered again: nothing moves
            limitRefusals.rememberedRequest(timestamp);
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), RejectReason.TOO_MANY_PENDING_REQUESTS);
            return;
        }
        captureOpeningEpochIfArmed();
        Account a = getOrCreateAccount(c.getUserId());
        RejectReason r = a.deposit(c.getAssetId(), c.getAmount());
        if (r.accepted()) {
            // Ack (echoing the correlationId) precedes the balance update, matching hold's order.
            sink.onDepositAck(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                    a.available(c.getAssetId()), false);
            sink.onBalanceUpdate(c.getUserId(), c.getAssetId(), a.available(c.getAssetId()), a.locked(c.getAssetId()));
            if (journalEnabled) {
                emitOpeningEpochIfPending();
                journal.onDeposit(++journalSeq, c.getUserId(), c.getAssetId(), c.getAmount(),
                        a.available(c.getAssetId()) + a.locked(c.getAssetId()), lastLogTime, logPosition,
                        c.getRequestIdHigh(), c.getRequestIdLow());
            }
            if (c.hasRequestId()) {
                orders.rememberMoney(c.getUserId(), c.getRequestIdHigh(), c.getRequestIdLow(), fingerprint,
                        RequestTable.KIND_DEPOSIT, c.getAmount(), lastLogTime);
            }
        } else {
            sink.onDepositReject(c.getCorrelationId(), c.getRequestIdHigh(), c.getRequestIdLow(), c.getUserId(),
                    c.getAssetId(), c.getAmount(), r);
        }
    }

    private void applyWithdraw(WithdrawCommand c, long timestamp) {
        if (!coreConfig.validAsset(c.getAssetId())) {
            return; // never a throw, never an account
        }
        final long fingerprint = OrderEngine.moneyFingerprint(c.getUserId(), c.getAssetId(), c.getAmount());
        if (c.hasRequestId()) {
            final var seen = orders.decided(c.getUserId(), c.getRequestIdHigh(), c.getRequestIdLow());
            if (seen != null) {
                // money commands are remembered only when ACCEPTED (a refused one may be retried as-is)
                if (!seen.matches(RequestTable.KIND_WITHDRAW, fingerprint)) {
                    sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(), RejectReason.REQUEST_ID_MISMATCH);
                } else {
                    final Account existing = accounts.get(c.getUserId());
                    sink.onWithdrawAck(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                            existing == null ? 0L : existing.available(c.getAssetId()), true);
                }
                return;
            }
        }
        if (!hold.open()) {
            hold.countRefused();
            sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(), heldMoneyReason());
            return;
        }
        // After the stored decision (a repeat of an accepted withdrawal keeps its answer) and before anything is read or
        // remembered: money that may already have moved in a lost part of the log must not leave
        if (startCheck.behind() || startCheck.openChecks() != 0) {
            sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                    startCheck.behind() ? RejectReason.CORE_BEHIND : RejectReason.START_CHECK);
            return;
        }
        Account a = accounts.get(c.getUserId());
        if (a == null) {
            // An unknown user holds nothing: the same reject the account itself would give, without
            // creating the account to find that out.
            sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                    c.getAmount() <= 0 ? RejectReason.INVALID_AMOUNT : RejectReason.INSUFFICIENT_FUNDS);
            return;
        }
        // An ADMIN session books corrections under the lock; customers' withdrawals never come from one
        final boolean throughLock = c.isAdmin() && a.withdrawalsBlocked();
        if (throughLock && !c.hasRequestId()) {
            // the money journal does not say who sent a record: the operator finds a correction again by its request id
            rejectUnauthorised(com.openexchange.core.infrastructure.generated.WithdrawDecoder.TEMPLATE_ID, c.getCorrelationId(),
                    c.getUserId(), CoreRejectReason.MISSING_REQUEST_ID, 0L);
            return;
        }
        if (a.withdrawalsBlocked() && !throughLock) { // not remembered: the same request works once the lock is gone
            sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(), RejectReason.ACCOUNT_LOCKED);
            return;
        }
        if (c.hasRequestId() && orders.noRoomFor(true)) {
            limitRefusals.rememberedRequest(timestamp);
            sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                    RejectReason.TOO_MANY_PENDING_REQUESTS);
            return;
        }
        captureOpeningEpochIfArmed();
        RejectReason r = a.withdraw(c.getAssetId(), c.getAmount());
        if (throughLock) {
            LOG.warn("ADMIN WITHDRAW through the account lock: user=%d asset=%d amount=%d requestId=%d/%d lockVersion=%d lockReason=%d"
                    + " correlationId=%d answer=%s", c.getUserId(), c.getAssetId(), c.getAmount(), c.getRequestIdHigh(),
                    c.getRequestIdLow(), a.lock().version(), a.lock().reason(), c.getCorrelationId(), r);
        }
        if (r.accepted()) {
            sink.onWithdrawAck(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(),
                    a.available(c.getAssetId()), false);
            sink.onBalanceUpdate(c.getUserId(), c.getAssetId(), a.available(c.getAssetId()), a.locked(c.getAssetId()));
            if (journalEnabled) {
                emitOpeningEpochIfPending();
                journal.onWithdraw(++journalSeq, c.getUserId(), c.getAssetId(), c.getAmount(),
                        a.available(c.getAssetId()) + a.locked(c.getAssetId()), lastLogTime, logPosition,
                        c.getRequestIdHigh(), c.getRequestIdLow());
            }
            if (c.hasRequestId()) {
                orders.rememberMoney(c.getUserId(), c.getRequestIdHigh(), c.getRequestIdLow(), fingerprint,
                        RequestTable.KIND_WITHDRAW, c.getAmount(), lastLogTime);
            }
        } else {
            sink.onWithdrawReject(c.getCorrelationId(), c.getUserId(), c.getAssetId(), c.getAmount(), r);
        }
    }

    /** A quarantined order whose leg the match engine does not have: that it ended, or what kept it (codes of the order engine). */
    public void logOrderWithoutLeg(final long orderId, final long userId, final long legId, final int assetId, final long hold,
                                   final int missing) {
        LOG.warn("ORDER WITHOUT A LEG: the match engine does not have leg %d of the quarantined order %d of user %d: %s; hold %d of asset %d",
                legId, orderId, userId, missing == 0 ? "ended, its hold is released under the account lock; compare with the match journal"
                + " and correct before the unlock" : "it stays, missing:"
                + ((missing & com.openexchange.core.application.engine.order.OrderEngine.NO_EXIT_ASKED) != 0 ? " a quarantine exit after the quarantine" : "")
                + ((missing & com.openexchange.core.application.engine.order.OrderEngine.WITHDRAWALS_NOT_BLOCKED) != 0 ? " the block of withdrawals" : "")
                + ((missing & com.openexchange.core.application.engine.order.OrderEngine.NEW_ORDERS_NOT_BLOCKED) != 0 ? " the block of new orders" : ""),
                hold, assetId);
    }

    /**
     * Judge a trade's own fields, mutating nothing. Returns {@code false} when the trade is REFUSED (unknown market,
     * non-positive price or quantity, notional overflow, bad party): a {@code SettleRejected} is emitted, nothing moves,
     * and the caller must NOT advance the journal cursor past it. Every one of these used to be a throw out of the apply
     * path, which would have latched this replica and, on replay, every replica. Refused with no reply before the genesis
     * CoreConfig. The order engine's trade apply runs this, then the binding of the trade to its orders, and only then
     * {@link #applySettle}: one judging step before the first mutation.
     */
    public boolean admitSettle(SettleCommand c, long timestamp) {
        if (refuseUnconfigured()) {
            return false;
        }
        observeLogTime(timestamp);
        final MarketDef m = coreConfig.market(c.getMarketId());
        if (m == null) {
            return refuseSettle(c, SettleRejectReason.UNKNOWN_MARKET, c.getMarketId());
        }
        if (c.getPrice() <= 0) {
            return refuseSettle(c, SettleRejectReason.INVALID_PRICE, c.getPrice());
        }
        if (c.getQuantity() <= 0) {
            return refuseSettle(c, SettleRejectReason.INVALID_QUANTITY, c.getQuantity());
        }
        if (c.getTakerUserId() <= 0 || c.getMakerUserId() <= 0) {
            return refuseSettle(c, SettleRejectReason.INVALID_PARTY,
                    c.getTakerUserId() <= 0 ? c.getTakerUserId() : c.getMakerUserId());
        }
        if (!FixedPoint.multiplyFits(c.getPrice(), c.getQuantity())) {
            return refuseSettle(c, SettleRejectReason.NOTIONAL_OVERFLOW, c.getPrice());
        }
        return true;
    }

    /**
     * Move the money of a trade the judging step accepted ({@link #admitSettle} and the order engine's binding: each side
     * names a live order of its party whose hold covers its debit). Reached only from the order engine's trade apply,
     * which admits exactly {@code lastAppliedTradeId + 1} (a duplicate or a gap is refused there, TRADE_GAP), so the
     * tradeId is always new here. Never throws.
     */
    public void applySettle(SettleCommand c, long timestamp) {
        final MarketDef m = coreConfig.market(c.getMarketId());
        captureOpeningEpochIfArmed();
        int base = m.baseAssetId();
        int quote = m.quoteAssetId();
        long baseAmt = c.getQuantity();
        long quoteAmt = FixedPoint.multiply(c.getPrice(), c.getQuantity());

        final long buyerUser, buyerOrder, sellerUser, sellerOrder;
        if (c.isTakerIsBuy()) {
            buyerUser = c.getTakerUserId();  buyerOrder = c.getTakerOrderId();
            sellerUser = c.getMakerUserId(); sellerOrder = c.getMakerOrderId();
        } else {
            buyerUser = c.getMakerUserId();  buyerOrder = c.getMakerOrderId();
            sellerUser = c.getTakerUserId(); sellerOrder = c.getTakerOrderId();
        }

        Account buyer = getOrCreateAccount(buyerUser);
        Account seller = getOrCreateAccount(sellerUser);
        settlement.settle(buyer, seller, buyerOrder, sellerOrder, base, quote, baseAmt, quoteAmt);
        lastAppliedTradeId = c.getTradeId();

        // Defense-in-depth accounting: a leg whose settle exhausted its hold (remaining hit 0) had
        // that hold removed at settle time — it never lingers as a tombstone awaiting a terminal
        // release that may never arrive. Pure hold-map bookkeeping; balances are untouched.
        if (settlement.buyerLeg().reapedExhaustedHold) {
            exhaustedHoldsReaped++;
        }
        if (settlement.sellerLeg().reapedExhaustedHold) {
            exhaustedHoldsReaped++;
        }

        // Invariant breach only: the binding judged that each hold covers its debit, so a leg that could not draw fully
        // from its order hold is a fault inside core. Nothing is taken from available; the shortfall is reported as
        // uncovered (drawnFromAvailable is always 0). Emitted BEFORE the balance lines (the fault explains them).
        // Deterministic, loud, never a throw — a throw here would re-crash the service on every log replay.
        if (settlement.buyerLeg().debitFaulted()) {
            settleFaultCount++;
            sink.onSettleFault(c.getTradeId(), buyerOrder, buyerUser, quote, 0L, settlement.buyerLeg().uncovered);
        }
        if (settlement.sellerLeg().debitFaulted()) {
            settleFaultCount++;
            sink.onSettleFault(c.getTradeId(), sellerOrder, sellerUser, base, 0L, settlement.sellerLeg().uncovered);
        }
        // The other half of a conservation breach: the PAYEE could not receive, because that asset's
        // total for their account has reached Long.MAX_VALUE (assets#18). Attributed to the party who
        // could not receive and reported in `uncovered`, which the message already defines as "could
        // not be moved". A dedicated wire field belongs with the next schema change, not here.
        if (settlement.buyerLeg().uncredited != 0) {
            settleFaultCount++;
            sink.onSettleFault(c.getTradeId(), sellerOrder, sellerUser, quote,
                    0L, settlement.buyerLeg().uncredited);
        }
        if (settlement.sellerLeg().uncredited != 0) {
            settleFaultCount++;
            sink.onSettleFault(c.getTradeId(), buyerOrder, buyerUser, base,
                    0L, settlement.sellerLeg().uncredited);
        }

        // Emit the four (user, asset) lines that changed, in a deterministic order.
        sink.onBalanceUpdate(buyerUser, quote, buyer.available(quote), buyer.locked(quote));
        sink.onBalanceUpdate(buyerUser, base, buyer.available(base), buyer.locked(base));
        sink.onBalanceUpdate(sellerUser, base, seller.available(base), seller.locked(base));
        sink.onBalanceUpdate(sellerUser, quote, seller.available(quote), seller.locked(quote));
        sink.onSettlementApplied(c.getTradeId(), buyerUser, sellerUser);

        if (journalEnabled) {
            emitOpeningEpochIfPending();
            journal.onSettle(++journalSeq, c.getTradeId(), c.getMarketId(), c.getPrice(), c.getQuantity(),
                    buyerUser, sellerUser, c.isTakerIsBuy(),
                    buyer.available(base) + buyer.locked(base), buyer.available(quote) + buyer.locked(quote),
                    seller.available(base) + seller.locked(base), seller.available(quote) + seller.locked(quote),
                    lastLogTime, logPosition);
        }
    }

    /** Refuse a trade before any mutation: SettleRejected with {@code reason} and {@code detail}, counted; returns false. */
    public boolean refuseSettle(SettleCommand c, SettleRejectReason reason, long detail) {
        settleRejectCount++;
        sink.onSettleRejected(c.getTradeId(), c.getMarketId(), c.getJournalPosition(), reason, detail);
        return false;
    }

    // ---- money journal (movements only; holds/releases never journal: they do not change totals) ----

    /**
     * Capture the opening-balance epoch from PRE-event state: one (userId, assetId, available+locked)
     * row per nonzero total, in ascending (userId, assetId) order. Runs only while journaling is armed
     * and nothing has been journaled yet ({@code journalSeq == 0}); rows are emitted by
     * {@link #emitOpeningEpochIfPending} only if the triggering apply succeeds, so a reject or dedupe
     * still journals nothing.
     */
    private void captureOpeningEpochIfArmed() {
        if (!journalEnabled || journalSeq != 0L) {
            return;
        }
        epochScratch.clear();
        forEachAccountByUserId(a -> {
            final long userId = a.userId();
            // forEachNonZeroBalance visits assets in ascending id order (dense array): deterministic.
            a.forEachNonZeroBalance((assetId, available, locked) ->
                    epochScratch.add(new long[] {userId, assetId, available + locked}));
        });
    }

    /**
     * First journaled event only ({@code journalSeq == 0}): emit the captured epoch rows, each
     * consuming a journalSeq, before the triggering event takes the next one. An empty capture
     * (empty or all-zero ledger) emits nothing: the epoch is implicit.
     */
    private void emitOpeningEpochIfPending() {
        if (journalSeq != 0L) {
            return;
        }
        for (int i = 0; i < epochScratch.size(); i++) {
            final long[] row = epochScratch.get(i);
            journal.onOpeningBalance(++journalSeq, row[0], (int) row[1], row[2], logPosition);
        }
        epochScratch.clear();
    }

    /** SetMoneyJournal off refused because the journal has a record; node-local, for the metrics. */
    private volatile long moneyJournalOffRefused;

    public long moneyJournalOffRefused() {
        return moneyJournalOffRefused;
    }

    /**
     * Arm or disarm the money journal cluster-wide. Applied from the log, so every replica flips at the
     * same position and a replay flips there too — the property that lets a bundle reproduce the ledger
     * it captured rather than a ledger that merely resembles it.
     *
     * <p>Off is refused once the journal has a record: a movement made while it is off takes no number, so nothing after
     * it (the projector, a start check, a restore) could tell that the movement is missing.</p>
     *
     * <p>Idempotent, emits no egress, and never touches {@code journalSeq}. Logged at WARN with the value, since the absence of this line is how an operator learns
     * their command never reached the log.</p>
     */
    private void applySetMoneyJournal(SetMoneyJournalCommand c, long timestamp) {
        if (refusedByHold(com.openexchange.core.infrastructure.generated.SetMoneyJournalDecoder.TEMPLATE_ID,
                c.getCorrelationId(), timestamp)) {
            return;
        }
        if (journalEnabled == c.isEnabled()) {
            LOG.warn("SetMoneyJournal: already %s (journalSeq=%d) — no change",
                    journalEnabled ? "ENABLED" : "DISABLED", journalSeq);
            return;
        }
        if (!c.isEnabled() && journalSeq > 0) {
            moneyJournalOffRefused++;
            LOG.warn("SetMoneyJournal REFUSED: the money journal stays ENABLED, it has records (journalSeq=%d,"
                    + " correlationId=%d); a movement made while it is off would be in no record", journalSeq,
                    c.getCorrelationId());
            return;
        }
        journalEnabled = c.isEnabled();
        LOG.warn("SetMoneyJournal APPLIED: money journal %s (journalSeq=%d, correlationId=%d)",
                journalEnabled ? "ENABLED" : "DISABLED", journalSeq, c.getCorrelationId());
        configApplied(timestamp);
    }

    // ---- read-only snapshot queries (leader answers; deterministic; no state mutation) ----

    /**
     * Answer a {@code QueryFeedPosition}: emit the journal consume position + settlement high-water
     * through the sink. Read-only; deterministic on every replica (egress is leader-gated downstream).
     */
    public void reportFeedPosition(long correlationId) {
        // The v7 tail is the FeedState (all zero before the bind: the initial 0, 0, FALSE, NONE)
        sink.onFeedPositionReport(correlationId, consumePosition, lastAppliedTradeId, journalEnabled, feed.boundMeEpoch(),
                feed.lastAppliedJournalSeq(), feed.latched(), feed.haltReason(), // the lane-halt table's reported latch
                feed.duplicateMismatchCount(), feed.lastDuplicateMismatchSeq(), feed.lastDuplicateMismatchIdentity(),
                feed.lastComparableJournalSeq());
    }

    /** Settle legs that faulted (drew from available / left an uncovered residue) since boot. */
    public long getSettleFaultCount() {
        return settleFaultCount;
    }

    /** Holds exhausted by a settle (drawn to remaining=0) and reaped at settle time since boot. */
    public long getExhaustedHoldsReaped() {
        return exhaustedHoldsReaped;
    }

    /** Feed settles refused before any mutation (SettleRejected emitted) since boot. Alarm target. */
    public long getSettleRejectCount() {
        return settleRejectCount;
    }

    /**
     * Answer a {@code RequestLedgerPage} ({@link LedgerPages}): the balances and holds of the users above
     * {@code afterUserId} that changed after {@code changedSince}. Read-only.
     */
    public void requestLedgerPage(final long correlationId, final long changedSince, final long afterUserId,
                                  final int maxRows) {
        ledgerPages.answer(sink, correlationId, changedSince, afterUserId, maxRows);
    }

    /** Answer a {@code RequestHaltState}: what stops the feed or the exchange, for the operator's two exits. Read-only. */
    public void requestHaltState(final long correlationId) {
        final List<HaltState.Gap> gaps = new ArrayList<>();
        for (int i = 0; i < feed.laneHaltCount(); i++) {
            gaps.add(new HaltState.Gap(feed.laneHaltIdentity(i), feed.laneHaltExpected(i), feed.laneHaltSeen(i),
                    feed.laneHaltLogPosition(i)));
        }
        final List<HaltState.Check> checks = new ArrayList<>();
        for (int i = 0; i < startCheck.openChecks(); i++) {
            checks.add(new HaltState.Check(startCheck.checkTerm(i), startCheck.checkTimeUs(i), startCheck.checkCursor(i),
                    startCheck.checkJournalSeq(i)));
        }
        sink.onHaltState(correlationId, new HaltState(gate.reasons(OrderEntryGate.GLOBAL), feed.lastAppliedJournalSeq(),
                feed.latchReason(), feed.latchExpectedSeq(), feed.latchSeenSeq(), feed.latchSkipSeq(), feed.latchTradeId(),
                feed.latchLogPosition(), feed.haltOverflow(), feed.overflowExpected(), feed.overflowSeen(),
                startCheck.openParts(), startCheck.olderParts(), startCheck.checksDropped(), startCheck.matchHead(),
                startCheck.moneyAnswered(), startCheck.behindCause(), startCheck.unreadHead(), startCheck.gaveUpHead(),
                startCheck.gaveUpCursor(), startCheck.gaveUpAtUs(), gaps, checks), logPosition);
    }

    // ---- account access ----

    public Account getOrCreateAccount(long userId) {
        Account a = accounts.get(userId);
        if (a == null) {
            a = new Account(userId, coreConfig::assetCount, ledgerChanges, holdPool);
            accounts.add(a);
            accountOrder.add(a);
        }
        return a;
    }

    /** The account for {@code userId}, or {@code null} if none exists yet. */
    public Account account(long userId) {
        return accounts.get(userId);
    }

    // ---- snapshot support ----

    public int accountCount() {
        return accounts.size();
    }

    /**
     * Visit every account in the order of its first touch. Use only where the result is order-insensitive (sums,
     * invariant checks): the order depends on the order users were first touched, not on state, so two
     * ledgers holding identical balances can traverse differently. Anything durable or client-visible
     * must use {@link #forEachAccountByUserId}.
     */
    public void forEachAccount(Consumer<Account> visitor) {
        accounts.forEach(visitor);
    }

    /**
     * Visit every account in ascending {@code userId} order, so the traversal is a pure function of
     * state rather than of replay history. The single ordering primitive: the snapshot codec and every
     * client-facing query go through this, because each place that sorted for itself was one more place
     * to forget to — and the place that forgot was the durable one.
     *
     * <p>Walks the accounts where they are, sorting and copying nothing; the visitor must not create an account.</p>
     */
    public void forEachAccountByUserId(Consumer<Account> visitor) {
        accountOrder.forEach(visitor);
    }

    public long getLastAppliedTradeId() {
        return lastAppliedTradeId;
    }

    public void setLastAppliedTradeId(long value) {
        this.lastAppliedTradeId = value;
    }

    public long getConsumePosition() {
        return consumePosition;
    }

    public void setConsumePosition(long value) {
        this.consumePosition = value;
    }

    /** Last assigned money-journal sequence (dense, starts at 1; 0 = nothing journaled yet). */
    public long getJournalSeq() {
        return journalSeq;
    }

    /** Restore the journal sequence from a snapshot (recovery only). */
    public void setJournalSeq(long value) {
        this.journalSeq = value;
    }

    // ---- log time, the deadline sweep, restore verification ----

    public void observeLogTime(long timestamp) {
        if (timestamp > lastLogTime) {
            lastLogTime = timestamp;
            orders.matchClock().logTime(timestamp);
        }
    }

    /** The derived deadline index; owners add and remove entries, the sweep pops them. */
    public DeadlineIndex deadlines() {
        return deadlines;
    }

    /**
     * The deadline sweep (one cluster TimerEvent, applied on every replica): pop the entries due at or
     * before the monotone log time, up to the limits of {@link DeadlineIndex#popDue}, and apply their expiry. A
     * request that is due and still waits no longer answers ({@link OrderEngine#decided}); an order that is due and still
     * waits is not expired yet. One-shot per entry, so a sweep that fires twice at the same time never applies an entry
     * twice (what makes re-arming after a restore safe).
     *
     * <p>While the exchange is held or sealed every deadline stands still: an expiry would release a hold. The lift ends
     * what became due.</p>
     *
     * @return entries popped
     */
    public int sweep(long timestamp) {
        observeLogTime(timestamp);
        if (!hold.open()) {
            return 0;
        }
        return deadlines.popDue(lastLogTime, this::onDeadline);
    }

    /** Nothing is due however late it is, so no sweep has to be armed. */
    public boolean deadlinesStandStill() {
        return !hold.open();
    }

    /** The last sweep reached a limit: entries are still due at the log time. Never while the deadlines stand still. */
    public boolean sweepIsBehind() {
        return hold.open() && !deadlines.isEmpty() && deadlines.firstDeadline() <= lastLogTime;
    }

    /** Ends everything that is due, whatever the limit of one sweep: at a lift and an opening nothing that is over may be given. */
    private void endAllDue() {
        while (deadlines.popDue(lastLogTime, this::onDeadline) > 0) {
            // a sweep stops at its limits
        }
    }

    /** The log time that counts for a remembered request: it stands still from the begin of a hold to its lift. */
    public long requestTime() {
        return hold.open() ? lastLogTime : hold.heldAt();
    }

    private void onDeadline(long deadlineUs, long id, int kind) {
        if (kind == DeadlineIndex.KIND_NO_MATCHING) {
            closeForNoMatching();
            return;
        }
        orders.onDeadline(deadlineUs, id, kind, lastLogTime);
    }

    public long getLastLogTime() {
        return lastLogTime;
    }

    /** Restore only. */
    public void setLastLogTime(long value) {
        this.lastLogTime = value;
    }

    public long getNextOrderId() {
        return nextOrderId;
    }

    /** Restore only. */
    public void setNextOrderId(long value) {
        this.nextOrderId = value;
    }

    public long getEventSeq() {
        return eventSeq;
    }

    /** Restore only. */
    public void setEventSeq(long value) {
        this.eventSeq = value;
    }

    public long getDispatchSeq() {
        return dispatchSeq;
    }

    /** Restore only. */
    public void setDispatchSeq(long value) {
        this.dispatchSeq = value;
    }

    /** ADOPTs refused because the ledger was not virgin. Node-local. */
    private long adoptOnNonVirginRefusedCount;

    public long adoptOnNonVirginRefusedCount() {
        return adoptOnNonVirginRefusedCount;
    }

    /**
     * Why this ledger is not virgin, or null when it is. Virgin is what a log with no recorded CoreConfig can leave
     * behind: before the genesis every money and order command is refused, so no account, hold, order, request,
     * user or market risk record, event, dispatch, feed or limits record exists and every replicated counter is at its
     * initial value. What is allowed before the genesis stays out of it: sessions, the money journal arm flag (not
     * journalSeq) and the log time.
     */
    public String virginBreach() {
        if (accounts.size() != 0) {
            return accounts.size() + " account(s), first user " + accountOrder.block(0).accounts[0].userId();
        }
        if (lastAppliedTradeId != 0L) {
            return "lastAppliedTradeId " + lastAppliedTradeId;
        }
        if (consumePosition != 0L) {
            return "consumePosition " + consumePosition;
        }
        if (journalSeq != 0L) {
            return "journalSeq " + journalSeq;
        }
        if (nextOrderId != 0L) {
            return "nextOrderId " + nextOrderId;
        }
        if (eventSeq != 0L) {
            return "eventSeq " + eventSeq;
        }
        if (dispatchSeq != 0L) {
            return "dispatchSeq " + dispatchSeq;
        }
        if (feed.boundMeEpoch() != 0L || feed.lastAppliedJournalSeq() != 0L || feed.latched() || !feed.haltTableEmpty()) {
            return "feed state (boundMeEpoch " + feed.boundMeEpoch() + ", lastAppliedJournalSeq " + feed.lastAppliedJournalSeq()
                    + ", latched " + feed.latched() + ", halt table empty " + feed.haltTableEmpty() + ")";
        }
        final OrderEntryGate genesisGate = new OrderEntryGate();
        for (int m = 0; m < coreConfig.marketSlots(); m++) {
            if (gate.state(m) != genesisGate.state(m) || gate.reason(m) != genesisGate.reason(m)
                    || gate.reasons(m) != genesisGate.reasons(m)) {
                return "gate " + m + " " + gate.state(m) + "/" + gate.reason(m) + " reasons 0x"
                        + Integer.toHexString(gate.reasons(m)) + " (genesis " + genesisGate.state(m) + "/"
                        + genesisGate.reason(m) + ")";
            }
        }
        if (limits.version() != 0L) {
            return "limits record version " + limits.version();
        }
        return orders.virginBreach();
    }

    /**
     * The structural invariants a restored ledger must satisfy before this node serves (layout page §3):
     * no negative balance, and for every (account, asset) {@code locked == Σ remaining} over that asset's
     * holds. Bytes that break them are a corrupt or foreign snapshot; the caller stops the node.
     *
     * @throws IllegalStateException naming the first breach
     */
    public void verifyRestoredInvariants() {
        final int assets = coreConfig.assetCount();
        final long[] sumHold = new long[assets];
        final Account[] offender = new Account[1];
        final String[] breach = new String[1];
        forEachAccountByUserId(acc -> {
            if (breach[0] != null) {
                return;
            }
            java.util.Arrays.fill(sumHold, 0L);
            acc.forEachHold((orderId, assetId, remaining) -> {
                final var order = orders.orders().get(orderId);
                if (order != null && (order.userId != acc.userId() || order.holdAssetId != assetId)) {
                    breach[0] = "hold does not match order " + orderId + " user=" + acc.userId() + " asset=" + assetId;
                    return;
                }
                if (assetId < 0 || assetId >= assets || remaining <= 0 || remaining > Long.MAX_VALUE - sumHold[assetId]) {
                    breach[0] = "invalid hold user=" + acc.userId() + " asset=" + assetId + " order=" + orderId;
                } else {
                    sumHold[assetId] += remaining;
                }
            });
            for (int a = 0; a < assets && breach[0] == null; a++) {
                if (acc.available(a) < 0 || acc.locked(a) < 0) {
                    breach[0] = "negative balance user=" + acc.userId() + " asset=" + a
                            + " available=" + acc.available(a) + " locked=" + acc.locked(a);
                } else if (acc.locked(a) != sumHold[a]) {
                    breach[0] = "locked != sum(holds) user=" + acc.userId() + " asset=" + a
                            + " locked=" + acc.locked(a) + " holds=" + sumHold[a];
                }
                offender[0] = acc;
            }
        });
        if (breach[0] != null) {
            throw new IllegalStateException("restored ledger fails its invariants: " + breach[0]);
        }
        // The gate reason sets and the feed state
        for (int m = 0; m < coreConfig.marketSlots(); m++) {
            final String g = gate.restoreBreach(m);
            if (g != null) {
                throw new IllegalStateException("restored gates fail their invariants: " + g);
            }
        }
        if (!gate.has(OrderEntryGate.GLOBAL, GateReason.GENESIS) && limitAboveMatch(limits.maxOpenOrders())) {
            throw new IllegalStateException("restored limits: maxOpenOrders " + limits.maxOpenOrders()
                    + " of an opened exchange is not below 80 percent of the matching engine's table of " + feed.meLedgerCapacity());
        }
        final String s = startCheckBreach();
        if (s != null) {
            throw new IllegalStateException("restored start check fails its invariants: " + s);
        }
        final String n = noMatchingBreach();
        if (n != null) {
            throw new IllegalStateException("restored NO_MATCHING state fails its invariants: " + n);
        }
        final String held = holdBreach();
        if (held != null) {
            throw new IllegalStateException("restored exchange hold fails its invariants: " + held);
        }
        if (feed.boundMeEpoch() != 0 && !matchBehaviours.knows(feed.meBehaviorVersion())) {
            throw new IllegalStateException("restored match behaviour " + feed.meBehaviorVersion()
                    + " is not known to this build");
        }
        final String f = feed.invariantBreach(lastAppliedTradeId);
        if (f != null) {
            throw new IllegalStateException("restored feed state fails its invariants: " + f);
        }
        if (!configured() && (feed.boundMeEpoch() != 0 || feed.lastAppliedJournalSeq() != 0 || feed.latched())) {
            throw new IllegalStateException("restored feed state is not empty before any CoreConfig");
        }
        // Nothing moves before the genesis, so an image with no CoreConfig must be virgin: money or orders in one
        // (sections 8, 10, 11 and 12 stripped from a live image, say) would otherwise restore and be adopted on top
        if (!configured()) {
            final String dirty = virginBreach();
            if (dirty != null) {
                throw new IllegalStateException("restored image records no CoreConfig but is not virgin: " + dirty);
            }
        }
        if (feed.boundMeEpoch() == 0 && gate.state(OrderEntryGate.GLOBAL) != GateState.SUSPENDED) {
            throw new IllegalStateException("restored core is unbound with GLOBAL " + gate.state(OrderEntryGate.GLOBAL));
        }
        // Every latch adds BRIDGE_HALT on GLOBAL; ADMIN OPEN is refused while latched
        final boolean bridgeHaltBit = (gate.reasons(OrderEntryGate.GLOBAL) & (1 << GateReason.BRIDGE_HALT.code())) != 0;
        if (feed.latched() && !bridgeHaltBit) {
            throw new IllegalStateException("restored core is latched " + feed.haltReason() + " without BRIDGE_HALT on GLOBAL");
        }
        // The lane-halt table, the overflow record and the holder set agree with the gate bit
        if (!configured() && !feed.haltTableEmpty()) {
            throw new IllegalStateException("restored lane-halt table is not empty before any CoreConfig");
        }
        final String h = feed.haltBreach(bridgeHaltBit);
        if (h != null) {
            throw new IllegalStateException("restored lane-halt table fails its invariants: " + h);
        }
        // EPOCH_MISMATCH is raised only against a bound epoch (D1 row 3, a non-stale 66)
        if (feed.latchReason() == FeedHaltReason.EPOCH_MISMATCH && feed.boundMeEpoch() == 0) {
            throw new IllegalStateException("restored EPOCH_MISMATCH latch on an unbound feed");
        }
        // 5.1 and 5.2 rules 1-7, each with its live rule (5.0)
        final String o = orders.orderRestoreBreach();
        if (o != null) {
            throw new IllegalStateException("restored orders fail their invariants: " + o);
        }
        final String l = orders.meLinkRestoreBreach();
        if (l != null) {
            throw new IllegalStateException("restored ME link (section 11) fails its invariants: " + l);
        }
        orders.countRestoreDiagnostics();
        orders.rebuildDerived();
        if (noMatchingSince != 0 && !gate.has(OrderEntryGate.GLOBAL, GateReason.NO_MATCHING)) {
            deadlines.add(noMatchingDeadline(), 0L, DeadlineIndex.KIND_NO_MATCHING);
        }
    }

    // ---- session authority and the order-entry gate ----

    public SessionRegistry sessions() {
        return sessions;
    }

    public OrderEntryGate gate() {
        return gate;
    }

    public OrderEngine orders() {
        return orders;
    }

    // ---- CoreConfig and the behaviour version ----

    /**
     * The node-local stop when this build cannot follow the recorded config, or cannot judge a CoreConfig: no restart
     * fixes either, so a member exits with 78.
     */
    private Runnable configFailFast = () -> { };

    public com.openexchange.core.application.engine.config.CoreConfigStateMachine coreConfig() {
        return coreConfig;
    }

    /**
     * The genesis id of the recorded CoreConfig, 0 while none is recorded. Replicated state (it comes from the log and
     * from the snapshot), so every member answers the same value; the query replies carry it.
     */
    public long recordedGenesisId() {
        final com.openexchange.core.domain.commands.CoreConfigCommand recorded = coreConfig.recorded();
        return recorded == null ? 0L : recorded.genesisId;
    }

    /**
     * The behaviour version of the recorded CoreConfig, 0 while none is recorded (the capability token
     * {@code recorded_behavior=}); no behaviour runs then and every money and order command is refused.
     */
    public long recordedBehaviorVersion() {
        final com.openexchange.core.domain.commands.CoreConfigCommand recorded = coreConfig.recorded();
        return recorded == null ? 0L : recorded.behaviorVersion;
    }

    /**
     * The wire ceiling of the recorded CoreConfig, 0 while none is recorded. Replicated state, equal on every member;
     * the ingress gate and the {@code core_max_wire_version} gauge read it.
     */
    public long recordedMaxWireVersion() {
        return coreConfig.recordedMaxWireVersion();
    }

    public void setConfigFailFast(Runnable failFast) {
        this.configFailFast = failFast;
    }

    /**
     * CoreConfig (70), ADMIN class. The one decision a build may be unable to take (a step it does not know, under a
     * newer leader) stops the node first: no state changes, nothing is written and nothing is answered.
     */
    public void applyCoreConfig(com.openexchange.core.domain.commands.CoreConfigCommand c, long timestamp) {
        var decision = coreConfig.decide(c);
        // a genesis on a used ledger is refused by every build, so that rule comes before the stop
        final String dirty = decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.ADOPT
                || (decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.INCOMPATIBLE
                && !coreConfig.configured()) ? virginBreach() : null;
        if (decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.INCOMPATIBLE && dirty == null) {
            LOG.error("CORE-CONFIG CRITICAL: configVersion=%d: %s; this build cannot follow the log (exiting)",
                    c.configVersion, coreConfig.termReason(c));
            configFailFast.run();
            return; // a stop that returns (tests): nothing changed
        }
        observeLogTime(timestamp);
        if (!hold.open() && (decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.ACCEPT
                || decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.SWITCH)) {
            hold.countRefused();
            sink.onAdminAck(c.correlationId, 70, AdminResult.REJECTED, heldReason().code(), coreConfig.recorded().configVersion);
            return; // the catalog stands still; an equal config, a stale and an invalid one keep their answers
        }
        if (dirty != null) {
            // A genesis installs its behaviour on an empty ledger only: anything a money or order command leaves behind
            // here came from somewhere other than this log (a doctored or foreign image), so it is never adopted
            adoptOnNonVirginRefusedCount++;
            LOG.warn("CoreConfig REJECTED INVALID: configVersion=%d: ADOPT on a non-virgin ledger: %s", c.configVersion, dirty);
            decision = com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.INVALID;
        } else if (decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.INVALID) {
            String why = com.openexchange.core.application.engine.config.CoreConfigStateMachine.invalidReason(c);
            if (why == null) {
                why = coreConfig.adoptRefusedReason(c);
            }
            if (why == null) {
                why = coreConfig.ceilingLoweredReason(c);
            }
            if (why == null) {
                why = coreConfig.termReason(c);
            }
            if (why != null) {
                LOG.warn("CoreConfig REJECTED INVALID: configVersion=%d: %s", c.configVersion, why);
            }
        }
        final long version = coreConfig.apply(decision, c);
        if (decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.ADOPT) {
            startCheck.genesis(clusterTime.toMicros(lastLogTime));
            matchingChanged(null);
        }
        selectWriters(); // the ack of a switch is the first frame of the new behaviour
        final AdminResult result;
        switch (decision) {
            case ADOPT: result = AdminResult.ADOPTED; break;
            case ACCEPT:
            case SWITCH: result = AdminResult.ACCEPTED; break;
            case DUPLICATE: result = AdminResult.DUPLICATE; break;
            case STALE: result = AdminResult.STALE; break;
            default: result = AdminResult.REJECTED; break;
        }
        sink.onAdminAck(c.correlationId, 70, result, result == AdminResult.REJECTED ? CoreRejectReason.INVALID.code() : 0, version);
        if (decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.ADOPT
                || decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.ACCEPT
                || decision == com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.SWITCH) {
            sink.onConfigApplied(com.openexchange.core.domain.ConfigKind.CORE, 0, version, logPosition);
            configApplied(timestamp);
            orders.workingChanged(OrderEntryGate.GLOBAL); // a market this config adds under open gates works from here
        }
    }

    /**
     * AddMarket (78), ADMIN class; refused with no reply before the genesis CoreConfig. Appends one market with its
     * first risk record, and the assets it brings, to the recorded catalog. The market starts closed: BOOK_PENDING until
     * the match engine reports its book ({@link #onMeMarketAdded}), and ADMIN until an operator opens it. Everything is
     * judged before anything changes, and everything changes at this one log position.
     */
    public void applyAddMarket(final AddMarketCommand c, final long timestamp) {
        if (refuseUnconfigured() || refusedByHold(78, c.correlationId(), timestamp)) {
            return;
        }
        observeLogTime(timestamp);
        final var recorded = coreConfig.recorded();
        final int marketId = c.market().marketId();
        if (recorded.behaviorVersion != com.openexchange.core.application.engine.config.CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION
                || c.genesisId() != recorded.genesisId) {
            refuseAddMarket(c, CoreRejectReason.INVALID, "behaviour " + recorded.behaviorVersion + ", genesisId "
                    + c.genesisId() + " (recorded " + recorded.genesisId + ")");
            return;
        }
        if (CatalogAddition.recorded(coreConfig, c)) {
            sink.onAdminAck(c.correlationId(), 78, AdminResult.DUPLICATE, 0, recorded.configVersion);
            return;
        }
        if (c.expectedConfigVersion() != recorded.configVersion) {
            sink.onAdminAck(c.correlationId(), 78, AdminResult.STALE, 0, recorded.configVersion);
            return;
        }
        if (catalogGenesisHeld()) {
            refuseAddMarket(c, CoreRejectReason.GATE_CLOSED, "the exchange was never opened");
            return;
        }
        final CoreRejectReason notNow = startCheck.behind() ? CoreRejectReason.CORE_BEHIND
                : startCheck.matchOlder() ? CoreRejectReason.MATCH_BEHIND
                : startCheck.openChecks() != 0 ? CoreRejectReason.START_CHECK
                : feed.boundMeEpoch() == 0 ? CoreRejectReason.ME_LANE_INACTIVE
                : feed.latched() ? CoreRejectReason.FEED_HALTED : null;
        if (notNow != null) {
            refuseAddMarket(c, notNow, "the core waits or its feed stands");
            return;
        }
        if (!journalEnabled) {
            refuseAddMarket(c, CoreRejectReason.INVALID, "the money journal is off");
            return;
        }
        final CatalogAddition addition = CatalogAddition.judge(recorded, c);
        if (addition.refusal() != null) {
            refuseAddMarket(c, CoreRejectReason.INVALID, addition.refusal());
            return;
        }
        captureOpeningEpochIfArmed();
        final long version = coreConfig.appendMarket(addition.catalog());
        orders.listMarket(marketId, c.risk());
        gate.setReasons(marketId, 1 << GateReason.BOOK_PENDING.code() | 1 << GateReason.ADMIN.code());
        LOG.info("AddMarket ACCEPTED: %s, %d new assets, configVersion=%d; closed until the match engine reports its book",
                c.market(), c.newAssets().length, version);
        sink.onAdminAck(c.correlationId(), 78, AdminResult.ACCEPTED, 0, version);
        sink.onConfigApplied(com.openexchange.core.domain.ConfigKind.CORE, 0, version, logPosition);
        sink.onConfigApplied(com.openexchange.core.domain.ConfigKind.RISK, marketId, c.risk().configVersion, logPosition);
        admissionChanged(marketId);
        emitOpeningEpochIfPending();
        journal.onMarketAdded(++journalSeq, lastLogTime, logPosition, marketId, c.market().baseAssetId(),
                c.market().quoteAssetId(), coreConfig.assetCount());
        configApplied(timestamp);
    }

    private void refuseAddMarket(final AddMarketCommand c, final CoreRejectReason reason, final String why) {
        LOG.warn("AddMarket REJECTED %s: marketId=%d: %s", reason, c.market().marketId(), why);
        sink.onAdminAck(c.correlationId(), 78, AdminResult.REJECTED, reason.code(), coreConfig.recorded().configVersion);
    }

    // ---- the limits record and the gateway queries ----

    /** What the bounds of the limits record refused on this node since its start. Node-local. */
    public com.openexchange.core.application.engine.config.LimitRefusals limitRefusals() {
        return limitRefusals;
    }

    /** The replicated limits record. */
    public com.openexchange.core.application.engine.config.CoreLimits limits() {
        return limits;
    }

    /**
     * CoreLimitsSet (77), ADMIN class; refused with no reply before the genesis CoreConfig. A structurally invalid record is
     * REJECTED INVALID; an equal version with equal values is DUPLICATE; a version at or below the recorded one is STALE.
     * Before the opening a second record may only raise the three bounds (else REJECTED GATE_CLOSED), and never may one name
     * fewer users or open orders than there are (REJECTED LIMIT_BELOW_USE), nor, once the matching engine is bound, more open
     * orders than its table is for (REJECTED LIMIT_ABOVE_MATCH, {@link com.openexchange.core.application.engine.config.MatchTable});
     * before that the opening asks ({@link #limitAboveMatch}). Otherwise the record is taken at this log
     * position: the two times for requests remembered from now on, the three bounds at once (nothing is forgotten early), and
     * the ring is resized keeping its newest events. While the exchange is held a record may only raise the three bounds (else
     * REJECTED EXCHANGE_HELD): an exchange that is full gets its room before the lift. A sealed one takes none
     * (REJECTED EXCHANGE_SEALED). Reply AdminAck then ConfigApplied{LIMITS, market 0}.
     */
    public void applyCoreLimitsSet(final long correlationId, final long configVersion, final long orderRequestTtlMs,
                                   final long moneyRequestTtlMs, final int orderEventRingCapacity,
                                   final int maxRememberedRequests, final int maxUsers, final int maxOpenOrders,
                                   final long timestamp) {
        if (refuseUnconfigured() || refusedByHold(77, correlationId, timestamp)) {
            return;
        }
        observeLogTime(timestamp);
        if (!hold.open() && !(limits.maxUsers() != 0 && limits.onlyRaises(orderRequestTtlMs, moneyRequestTtlMs,
                orderEventRingCapacity, maxRememberedRequests, maxUsers, maxOpenOrders))) {
            hold.countRefused(); // a hold takes more room and nothing else
            sink.onAdminAck(correlationId, 77, AdminResult.REJECTED, heldReason().code(), 0L);
            return;
        }
        final var decision = limits.decide(configVersion, orderRequestTtlMs, moneyRequestTtlMs, orderEventRingCapacity,
                maxRememberedRequests, maxUsers, maxOpenOrders);
        switch (decision) {
            case INVALID:
                sink.onAdminAck(correlationId, 77, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), limits.version());
                return;
            case DUPLICATE:
                sink.onAdminAck(correlationId, 77, AdminResult.DUPLICATE, 0, limits.version());
                return;
            case STALE:
                sink.onAdminAck(correlationId, 77, AdminResult.STALE, 0, limits.version());
                return;
            default:
                break;
        }
        if (limits.version() != 0 && catalogGenesisHeld() && !limits.onlyRaises(orderRequestTtlMs, moneyRequestTtlMs,
                orderEventRingCapacity, maxRememberedRequests, maxUsers, maxOpenOrders)) {
            sink.onAdminAck(correlationId, 77, AdminResult.REJECTED, CoreRejectReason.GATE_CLOSED.code(), limits.version());
            return;
        }
        if (maxUsers < accounts.size() || maxOpenOrders < orders.openOrderPlaces()) {
            sink.onAdminAck(correlationId, 77, AdminResult.REJECTED, CoreRejectReason.LIMIT_BELOW_USE.code(), limits.version());
            return;
        }
        if (limitAboveMatch(maxOpenOrders)) {
            sink.onAdminAck(correlationId, 77, AdminResult.REJECTED, CoreRejectReason.LIMIT_ABOVE_MATCH.code(), limits.version());
            return;
        }
        limits.set(configVersion, orderRequestTtlMs, moneyRequestTtlMs, orderEventRingCapacity, maxRememberedRequests, maxUsers,
                maxOpenOrders);
        holdPool.keepAtMost(maxOpenOrders);
        orders.eventRing().resize(orderEventRingCapacity);
        sink.onAdminAck(correlationId, 77, AdminResult.ACCEPTED, 0, limits.version());
        sink.onConfigApplied(com.openexchange.core.domain.ConfigKind.LIMITS, 0, limits.version(), logPosition);
        configApplied(timestamp);
    }

    /**
     * Whether the matching engine is bound and its table is too small for {@code maxOpenOrders}. No exchange is open while the
     * recorded bound is one: GENESIS closes the global gate from the start, and only an ADMIN OPEN takes it away, which needs
     * the binding and asks this. From then on the binding and the size of the table stay, and every later record is asked.
     * What opens the gate again by itself takes away its own reason and never GENESIS: the end of BRIDGE_HALT
     * ({@link #reopen}), of ME_CAPACITY ({@link #clearGateInternally}), of a start check ({@link #startCheckChanged}), of
     * NO_MATCHING ({@link #matchingChanged}) and of a hold ({@link #holdChanged}). A snapshot that says otherwise is refused
     * ({@link #verifyRestoredInvariants}).
     */
    private boolean limitAboveMatch(final int maxOpenOrders) {
        return feed.boundMeEpoch() != 0
                && !com.openexchange.core.application.engine.config.MatchTable.holds(maxOpenOrders, feed.meLedgerCapacity());
    }

    /** Restore the limits record (snapshot section); the ring section that follows carries its own capacity. */
    public void restoreLimits(final long version, final long orderRequestTtlMs, final long moneyRequestTtlMs,
                              final int orderEventRingCapacity, final int maxRememberedRequests, final int maxUsers,
                              final int maxOpenOrders) {
        limits.set(version, orderRequestTtlMs, moneyRequestTtlMs, orderEventRingCapacity, maxRememberedRequests, maxUsers,
                maxOpenOrders);
        holdPool.keepAtMost(maxOpenOrders);
    }

    /** The accounts that ever had a lock, by user: a snapshot reads these, not every account. */
    private final java.util.TreeMap<Long, Account> accountLocks = new java.util.TreeMap<>();
    /** How many of them block something now. */
    private int lockedAccounts;

    public int lockedAccounts() {
        return lockedAccounts;
    }

    /** Accounts with a lock record, an unlocked one included. */
    public int accountLockCount() {
        return accountLocks.size();
    }

    /** Every account with a lock record, ascending by user. */
    public void forEachAccountLock(final java.util.function.Consumer<Account> visitor) {
        accountLocks.values().forEach(visitor);
    }

    /** Also the restore's way to set a lock, so that the list and the count follow. */
    public void putAccountLock(final Account account, final AccountLock lock) {
        if (account.lock() != null && account.lock().locked()) {
            lockedAccounts--;
        }
        account.lock(lock);
        if (lock.locked()) {
            lockedAccounts++;
        }
        accountLocks.put(account.userId(), account);
    }

    /**
     * SetAccountLock (79), ADMIN: the whole lock state of one account. The flags and the reason are the raw wire values. A
     * repeat of the last change is DUPLICATE; a command decided on another lock version is STALE, so a late repeat of an older
     * one cannot undo a newer decision. Taken while the exchange is held; the table of the hold refuses it after the seal.
     */
    public void applySetAccountLock(final long correlationId, final long requestIdHigh, final long requestIdLow, final long userId,
                                    final long expectedVersion, final int withdrawals, final int newOrders, final int reason,
                                    final long timestamp) {
        if (refuseUnconfigured() || refusedByHold(79, correlationId, timestamp)) {
            return;
        }
        observeLogTime(timestamp);
        final Account account = accounts.get(userId);
        final AccountLock now = account == null ? null : account.lock();
        final long version = now == null ? 0L : now.version();
        if (!AccountLock.valid(requestIdHigh, requestIdLow, withdrawals, newOrders, reason)) {
            sink.onAdminAck(correlationId, 79, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), version);
            return;
        }
        if (account == null) {
            sink.onAdminAck(correlationId, 79, AdminResult.REJECTED, CoreRejectReason.UNKNOWN_USER.code(), 0L);
            return;
        }
        final AccountLock next = new AccountLock(expectedVersion + 1, requestIdHigh, requestIdLow, withdrawals == 1, newOrders == 1, reason);
        if (now != null && now.requestIdHigh() == requestIdHigh && now.requestIdLow() == requestIdLow) {
            final boolean same = now.equals(next);
            sink.onAdminAck(correlationId, 79, same ? AdminResult.DUPLICATE : AdminResult.REJECTED,
                    same ? 0 : CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH.code(), version);
            return;
        }
        if (expectedVersion != version) {
            sink.onAdminAck(correlationId, 79, AdminResult.STALE, 0, version);
            return;
        }
        putAccountLock(account, next);
        LOG.warn("ACCOUNT LOCK of user %d: withdrawals %s, new orders %s, reason %s, lockVersion %d, requestId=%d/%d; before:"
                + " withdrawals %s, new orders %s", userId, next.withdrawals() ? "BLOCKED" : "open", next.newOrders() ? "BLOCKED" : "open",
                com.openexchange.core.infrastructure.generated.AccountLockReason.get((short) reason), next.version(), requestIdHigh,
                requestIdLow, now != null && now.withdrawals() ? "BLOCKED" : "open", now != null && now.newOrders() ? "BLOCKED" : "open");
        sink.onAdminAck(correlationId, 79, AdminResult.ACCEPTED, 0, next.version());
    }

    /**
     * RequestUserBalances (55), ORIGIN-only reply, read-only: the user's balance lines and whether an account record
     * exists. Asking about a user never creates an account.
     */
    public void requestUserBalances(final long correlationId, final long userId) {
        final Account account = accounts.get(userId);
        sink.onUserBalances(correlationId, userId, account != null, logPosition, account);
    }

    /**
     * RequestCoreConfig (56), ORIGIN-only reply, read-only: the recorded config, the limits record, the global gate and
     * per market the risk limits a client needs with the market's own gate and breaker state.
     */
    public void requestCoreConfig(final long correlationId) {
        sink.onCoreConfigReport(correlationId, configReport, logPosition);
    }

    private final com.openexchange.core.domain.CoreConfigReportView configReport = new ConfigReport();

    /** A live view over the recorded state; valid during the sink call only. */
    private final class ConfigReport implements com.openexchange.core.domain.CoreConfigReportView {
        private com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef market(final int index) {
            return coreConfig.recorded().markets[index];
        }

        @Override public long configVersion() { return coreConfig.recorded() == null ? 0L : coreConfig.recorded().configVersion; }
        @Override public long behaviorVersion() { return coreConfig.behaviorVersion(); }
        @Override public long limitsVersion() { return limits.version(); }
        @Override public long orderRequestTtlMs() { return limits.orderRequestTtlMs(); }
        @Override public long moneyRequestTtlMs() { return limits.moneyRequestTtlMs(); }
        @Override public int orderEventRingCapacity() { return limits.orderEventRingCapacity(); }
        @Override public int maxRememberedRequests() { return limits.maxRememberedRequests(); }
        @Override public int maxUsers() { return limits.maxUsers(); }
        @Override public int maxOpenOrders() { return limits.maxOpenOrders(); }
        @Override public long genesisId() { return recordedGenesisId(); }
        @Override public long maxWireVersion() { return coreConfig.recordedMaxWireVersion(); }
        @Override public int gateStateCode() { return gate.state(OrderEntryGate.GLOBAL).code(); }
        @Override public int gateReasons() { return gate.reasons(OrderEntryGate.GLOBAL); }
        @Override public int marketCount() { return coreConfig.recorded() == null ? 0 : coreConfig.recorded().markets.length; }
        @Override public int marketId(final int index) { return market(index).marketId(); }
        @Override public String symbol(final int index) { return market(index).symbol(); }
        @Override public int baseAssetId(final int index) { return market(index).baseAssetId(); }
        @Override public int quoteAssetId(final int index) { return market(index).quoteAssetId(); }
        @Override public long tickSize(final int index) { return market(index).tickSize(); }
        @Override public long minPrice(final int index) { return market(index).minPrice(); }
        @Override public long maxPrice(final int index) { return market(index).maxPrice(); }
        @Override public long lotSize(final int index) { return market(index).lotSize(); }
        @Override public long minQuantity(final int index) { return orders.market(market(index).marketId()).minQuantity; }
        @Override public long maxQuantity(final int index) { return orders.market(market(index).marketId()).maxQuantity; }
        @Override public long minNotional(final int index) { return orders.market(market(index).marketId()).minNotional; }
        @Override public long maxNotional(final int index) { return orders.market(market(index).marketId()).maxNotional; }
        @Override public boolean moneyJournalEnabled() { return journalEnabled; }
        @Override public long boundMeEpoch() { return feed.boundMeEpoch(); }
        @Override public long meConfigVersion() { return feed.meConfigVersion(); }
        @Override public long meBehaviorVersion() { return feed.meBehaviorVersion(); }
        @Override public long meLedgerCapacity() { return feed.meLedgerCapacity(); }
        @Override public int meMaxWireVersion() { return feed.meMaxWireVersion(); }
        @Override public long riskConfigVersion(final int index) { return orders.market(market(index).marketId()).configVersion; }
        @Override public int priceCollarBps(final int index) { return orders.market(market(index).marketId()).priceCollarBps; }
        @Override public int maxOrdersPerSec(final int index) { return orders.market(market(index).marketId()).maxOrdersPerSec; }
        @Override public int maxOrdersPerMin(final int index) { return orders.market(market(index).marketId()).maxOrdersPerMin; }
        @Override public int maxOpenOrders(final int index) { return orders.market(market(index).marketId()).maxOpenOrders; }
        @Override public long maxPositionPerMarket(final int index) { return orders.market(market(index).marketId()).maxPositionPerMarket; }
        @Override public int marketBuySlippageBps(final int index) { return orders.market(market(index).marketId()).marketBuySlippageBps; }
        @Override public int marketGateStateCode(final int index) { return gate.state(market(index).marketId()).code(); }
        @Override public int marketGateReasons(final int index) { return gate.reasons(market(index).marketId()); }
        @Override public com.openexchange.core.domain.HaltedBy haltedBy(final int index) { return orders.market(market(index).marketId()).haltedBy; }
        @Override public int assetCount() { return coreConfig.recorded() == null ? 0 : coreConfig.recorded().assets.length; }
        @Override public int assetId(final int index) { return coreConfig.recorded().assets[index].assetId(); }
        @Override public String assetCode(final int index) { return coreConfig.recorded().assets[index].code(); }
        @Override public int assetScale(final int index) { return coreConfig.recorded().assets[index].scale(); }
    }

    /** A restored config this build cannot run: the node must not serve. */
    public void crossCheckConfigOrFail(String context) {
        String mismatch = coreConfig.crossCheck();
        if (mismatch == null && feed.boundMeEpoch() != 0 && !matchBehaviours.knows(feed.meBehaviorVersion())) {
            mismatch = "match behaviour " + feed.meBehaviorVersion() + " is not known to this build";
        }
        if (mismatch != null) {
            LOG.error("CORE-CONFIG CRITICAL (%s): this node cannot run the cluster's recorded config: %s; exiting (fail-fast)",
                    context, mismatch);
            configFailFast.run();
        }
    }

    /**
     * A leadership term event of the log: which build leads the term and, after the genesis, the jump of the order ids
     * and a start check. A reader restored from an image can be handed an event the image already holds; that one
     * changes nothing.
     *
     * <p>From the last log time to the event no command could come in, so that time does not count for the remembered
     * request ids: here and not later, because a sweep may be the next entry. While requests are remembered a leader logs
     * a sweep every 100 ms, so the last log time is when the cluster last ran. An election of two seconds counts like an
     * outage of hours. With a limit below which nothing is given, a request sent shortly before an outage just under it
     * would be forgotten when the cluster is back, and the client's repeat would be booked twice. It is one offset for all
     * of them, so it costs the same at every term. A clock behind the last log time gives nothing. While the exchange is
     * held no sweep forgets any; the lift gives back the whole time.</p>
     *
     * @return true when the event was new
     */
    public boolean onLeadershipTerm(final long term, final long eventLogPosition, final long timestamp, final int appVersion) {
        if (!coreConfig.leadershipTerm(eventLogPosition, appVersion)) {
            return false;
        }
        if (coreConfig.configured()) {
            setLogPosition(eventLogPosition);
            final long stoodStill = timestamp - lastLogTime;
            if (hold.open() && stoodStill > 0L) {
                orders.keepRequestsFor(stoodStill);
            }
            observeLogTime(timestamp);
            final long nowUs = clusterTime.toMicros(lastLogTime);
            final int before = heldMissing();
            nextOrderId = startCheck.skipIds(nextOrderId, nowUs);
            startCheck.open(term, nowUs, journalSeq, feed.lastAppliedJournalSeq(), journalEnabled);
            startCheckChanged(true);
            announceMissing(before);
        }
        return true;
    }

    // ---- the start check: is this core older than its match engine or its money database? ----

    private final StartCheck startCheck = new StartCheck();
    private final long[] reportTerms = new long[StartCheck.MAX_CHECKS];
    private final long[] reportTimes = new long[StartCheck.MAX_CHECKS];
    private final long[] reportValues = new long[StartCheck.MAX_CHECKS];

    public StartCheck startCheck() {
        return startCheck;
    }

    /** The start check for a reader. */
    public com.openexchange.core.domain.StartCheckView startCheckView() {
        return startCheck;
    }

    /** The number of open start checks. */
    public int openStartChecks() {
        return startCheck.openChecks();
    }

    /**
     * The timer entry a leader logs at its own term event when its process already ran in an earlier term: it lost
     * nothing, so the check of that term closes, unless another one came up meanwhile.
     */
    public void onOwnStartCheckPassed(final long term, final long timestamp) {
        observeLogTime(timestamp);
        final int before = heldMissing();
        startCheckChanged(startCheck.closeOwn(term));
        announceMissing(before);
    }

    /** Scratch for the entries of one report, oldest first; {@link #applyStartCheckReport} reads the first {@code count}. */
    public void startCheckEntry(final int index, final long term, final long checkTimeUs, final long value) {
        reportTerms[index] = term;
        reportTimes[index] = checkTimeUs;
        reportValues[index] = value;
    }

    /** StartCheckReport (83): the match engine's or the money database's answer. No reply; what is dropped is counted. */
    public void applyStartCheckReport(final boolean match, final int count, final long timestamp) {
        observeLogTime(timestamp);
        startCheck.cursorAt(feed.lastAppliedJournalSeq());
        final int before = startCheck.visible();
        final StartCheck.Report r = match ? startCheck.reportMatch(reportTerms, reportTimes, reportValues, count)
                : startCheck.reportMoney(reportTerms, reportTimes, reportValues, count);
        if (r == StartCheck.Report.MONEY_AHEAD && coreBehind(CoreBehindCause.MONEY_AHEAD, startCheck.moneyAhead(), 0L)) {
            return; // announced with the proof
        }
        startCheckChanged(startCheck.visible() != before);
    }

    /**
     * StartCheckPass (84), ADMIN: pass a part of the newest check that does not answer, or the operator's own part, which
     * is the last one and closes every check. While the match engine has reported
     * entries this core has not read, the match part passes only with {@code neverReadHead} = the highest head it reported:
     * the operator states that the entries up to it will never be read. That moves no cursor and applies nothing. 0 = an
     * ordinary pass.
     */
    public void applyStartCheckPass(final long correlationId, final long term, final long checkTimeUs, final int part,
                                    final long neverReadHead, final long timestamp) {
        if (refusedByHold(84, correlationId, timestamp)) {
            return;
        }
        observeLogTime(timestamp);
        startCheck.cursorAt(feed.lastAppliedJournalSeq());
        final boolean match = part == com.openexchange.core.domain.StartCheckView.PART_MATCH;
        final boolean last = part == com.openexchange.core.domain.StartCheckView.PART_OPERATOR;
        final CoreRejectReason refused = !startCheck.isNewest(term, checkTimeUs) ? CoreRejectReason.INVALID
                : (match || last) && startCheck.matchOlder() ? CoreRejectReason.MATCH_BEHIND
                : startCheck.behind() ? CoreRejectReason.CORE_BEHIND // no part leads out of that state
                : match && neverReadHead != startCheck.unreadHead() && !startCheck.gaveUp(neverReadHead)
                ? (startCheck.unreadHead() != 0 ? CoreRejectReason.START_CHECK : CoreRejectReason.INVALID)
                : !match && neverReadHead != 0 ? CoreRejectReason.INVALID
                : last && startCheck.openParts() != part ? CoreRejectReason.START_CHECK : null;
        if (refused != null) {
            startCheck.countPassRefused();
            if (match && refused == CoreRejectReason.START_CHECK) {
                LOG.warn("START CHECK of term %d: the pass of the part match, naming head %d, is refused (request %d): %s", term,
                        neverReadHead, correlationId, missingMatchEntries());
            }
            sink.onAdminAck(correlationId, 84, AdminResult.REJECTED, refused.code(), 0L);
            return;
        }
        if ((startCheck.openParts() & part) == 0) {
            sink.onAdminAck(correlationId, 84, AdminResult.DUPLICATE, 0, 0L); // it has passed already
            return;
        }
        if (last) {
            startCheck.passOperator();
            LOG.warn("START CHECK of term %d, check time %d: the operator passed it, the exchange goes on (request %d)", term,
                    checkTimeUs, correlationId);
        } else if (neverReadHead != 0) {
            startCheck.giveUp(clusterTime.toMicros(lastLogTime));
            LOG.warn("START CHECK of term %d, check time %d: the operator passed the part match and stated that match journal"
                    + " entries %d to %d will never be read (request %d): what they say, trades included, is missing in the books",
                    term, checkTimeUs, startCheck.gaveUpCursor() + 1, neverReadHead, correlationId);
        } else {
            startCheck.pass(part);
            LOG.warn("START CHECK of term %d, check time %d: the operator passed the part %s (request %d)", term, checkTimeUs,
                    match ? "match" : "money", correlationId);
        }
        sink.onAdminAck(correlationId, 84, AdminResult.ACCEPTED, 0, 0L);
        startCheckChanged(true);
    }

    /**
     * Which entries of the match engine's journal this core knows of and has not read, and what ends that, in words; null
     * when there are none. The probe thread reads it too: its numbers can then be a few entries old.
     */
    public String missingMatchEntries() {
        final long cursor = feed.lastAppliedJournalSeq();
        final long seen = feed.nearestGapSeen();
        final long head = startCheck.unreadHead();
        final boolean gap = seen > cursor + 1;
        if (!gap && head <= cursor) {
            return null;
        }
        final StringBuilder what = new StringBuilder(640);
        if (gap) {
            what.append("match journal entries ").append(cursor + 1).append(" to ").append(seen - 1)
                    .append(" are missing: the core has read up to ").append(cursor).append(" and was given ").append(seen);
        }
        if (head > cursor) {
            final FeedHaltReason halt = feed.latchReason();
            what.append(gap ? "; " : "").append("match journal entries ").append(cursor + 1).append(" to ").append(head)
                    .append(" are not read yet: the match engine reported them")
                    .append(startCheck.openChecks() == 0 ? "" : " and the start check waits for them")
                    .append(halt == FeedHaltReason.NONE ? "" : "; the feed is halted (" + halt + ")");
        }
        what.append(". It ends by itself when they arrive. If the match engine's journal does not have them any more, the feed"
                + " stops for good at the next entry after them: restore the core from a newer backup, or start again with a new"
                + " genesis");
        if (head > cursor) {
            what.append(". Until they are read a start check passes the match part only when an operator names entry ").append(head)
                    .append(" as one that will never be read (start-check-pass); the trades in those entries are then missing in"
                            + " the books");
        }
        return what.toString();
    }

    /**
     * After anything that can move a start check: set the three gate reasons from the state, announce the change. The order
     * entry gate and the held withdrawals follow in the same entry.
     */
    private void startCheckChanged(final boolean changed) {
        startCheck.cursorAt(feed.lastAppliedJournalSeq());
        if (!changed) {
            return;
        }
        final boolean gates = setGlobal(GateReason.START_CHECK, startCheck.openChecks() != 0)
                | setGlobal(GateReason.MATCH_BEHIND, startCheck.matchOlder())
                | setGlobal(GateReason.CORE_BEHIND, startCheck.behind());
        emitStartCheck(false); // before the gate: what follows a reopening is about orders again
        if (gates) {
            admissionChanged(OrderEntryGate.GLOBAL);
        }
    }

    private boolean setGlobal(final GateReason reason, final boolean on) {
        return on ? gate.addReason(OrderEntryGate.GLOBAL, reason) : gate.clearReason(OrderEntryGate.GLOBAL, reason);
    }

    private void emitStartCheck(final boolean toOrigin) {
        sink.onStartCheckState(startCheck, clusterTime.toMicros(lastLogTime), logPosition, toOrigin);
    }

    /**
     * The proof that this core lost a part of its log: the record, the gate, the held withdrawals and the stopped feed,
     * all in this entry. The first proof is kept; nothing leaves this state.
     *
     * @return whether it was the first proof
     */
    private boolean coreBehind(final CoreBehindCause cause, final long seq, final long orderId) {
        if (!startCheck.proveBehind(cause, seq, orderId, clusterTime.toMicros(lastLogTime))) {
            return false;
        }
        LOG.error("CORE BEHIND: %s, sequence %d, order %d: this core lost a part of its log that its match engine or its"
                + " money database still has; the exchange is closed and the feed is stopped%s", cause, seq, orderId,
                cause == CoreBehindCause.MONEY_AHEAD ? "; deposits wait too, as their numbers in the money journal are taken. It goes on through a restore only. A"
                        + " PAYLOAD_CONFLICT of the money projector is expected; repair nothing in the database by hand" : "");
        final long next = Math.max(1L, feed.lastAppliedJournalSeq() + 1);
        writeLatch(FeedHaltReason.CORE_BEHIND, next, cause == CoreBehindCause.MONEY_AHEAD ? next : seq, 0L, 0L, 0L, 0L, 0L);
        startCheckChanged(true);
        return true;
    }

    /** Null when the restored start check agrees with the scalars, the gate and the feed latch of the image. */
    private String startCheckBreach() {
        if (!configured()) {
            return startCheck.genesisTimeUs() == 0 && startCheck.rangeCount() == 0 && startCheck.openChecks() == 0
                    && !startCheck.behind() && startCheck.unreadHead() == 0 && startCheck.gaveUpHead() == 0
                    ? null : "it holds state before any CoreConfig";
        }
        final String own = startCheck.restoreBreach(nextOrderId, clusterTime.toMicros(lastLogTime), journalSeq,
                feed.lastAppliedJournalSeq());
        if (own != null) {
            return own;
        }
        if (gate.has(OrderEntryGate.GLOBAL, GateReason.START_CHECK) != (startCheck.openChecks() != 0)
                || gate.has(OrderEntryGate.GLOBAL, GateReason.MATCH_BEHIND) != startCheck.matchOlder()
                || gate.has(OrderEntryGate.GLOBAL, GateReason.CORE_BEHIND) != startCheck.behind()) {
            return "the global gate reasons 0x" + Integer.toHexString(gate.reasons(OrderEntryGate.GLOBAL)) + " with "
                    + startCheck.openChecks() + " open checks, older parts " + startCheck.olderParts() + ", cause "
                    + startCheck.behindCause();
        }
        return (feed.latchReason() == FeedHaltReason.CORE_BEHIND) == startCheck.behind() ? null
                : "feed latch " + feed.latchReason() + " with cause " + startCheck.behindCause();
    }

    // ---- nothing matches: no forwarder or no bridge ----

    /**
     * So long without a registered forwarder or without a registered bridge, in log time, and the global gate closes with
     * NO_MATCHING. Part of the behaviour, not a setting: two members with another value would differ.
     */
    public static final long NO_MATCHING_AFTER_SECONDS = 5;

    /** The log time from which on no forwarder or no bridge was registered, in cluster time; 0 while both are. */
    private long noMatchingSince;

    public long noMatchingSince() {
        return noMatchingSince;
    }

    /** Restore only. */
    public void restoreNoMatchingSince(final long since) {
        this.noMatchingSince = since;
    }

    /** SessionClose of a known session. */
    public void onSessionClose(final long sessionId, final long timestamp) {
        observeLogTime(timestamp);
        sessions.close(sessionId);
        matchingChanged(null);
    }

    /**
     * After every entry that can add or remove a registered forwarder or bridge, and at the genesis. The time runs from
     * the entry that left the pair incomplete; when the other one goes too it keeps running. The entry that completes the
     * pair ends it and takes back its own gate reason, no other one.
     *
     * @param registered the class whose registration this entry applied, for the log line; null for every other entry
     */
    private void matchingChanged(final SessionClass registered) {
        if (!coreConfig.configured()) {
            return; // the time runs from the genesis
        }
        final boolean matching = bothRegistered();
        if (matching == (noMatchingSince == 0)) {
            return;
        }
        if (!matching) {
            noMatchingSince = Math.max(1L, lastLogTime);
            deadlines.add(noMatchingDeadline(), 0L, DeadlineIndex.KIND_NO_MATCHING);
            return;
        }
        deadlines.remove(noMatchingDeadline(), 0L, DeadlineIndex.KIND_NO_MATCHING);
        final long since = noMatchingSince;
        noMatchingSince = 0L;
        if (setGlobal(GateReason.NO_MATCHING, false)) {
            sessionLog.matchingBack(registered, clusterTime.toMicros(since), gate.state(OrderEntryGate.GLOBAL),
                    gate.reasons(OrderEntryGate.GLOBAL));
            admissionChanged(OrderEntryGate.GLOBAL);
        }
    }

    private final com.openexchange.core.application.engine.session.SessionLog sessionLog =
            new com.openexchange.core.application.engine.session.SessionLog();

    /** What a live member says about its sessions; no state. */
    public com.openexchange.core.application.engine.session.SessionLog sessionLog() {
        return sessionLog;
    }

    private boolean bothRegistered() {
        return sessions.registeredCount(SessionClass.FORWARDER) > 0 && sessions.registeredCount(SessionClass.BRIDGE) > 0;
    }

    private long noMatchingDeadline() {
        return clusterTime.plus(noMatchingSince, clusterTime.seconds(NO_MATCHING_AFTER_SECONDS));
    }

    /** The sweep reached the deadline, which is only there while the pair is incomplete. */
    private void closeForNoMatching() {
        sessionLog.matchingLost(sessions.registeredCount(SessionClass.FORWARDER), sessions.registeredCount(SessionClass.BRIDGE),
                clusterTime.toMicros(noMatchingSince));
        setGlobal(GateReason.NO_MATCHING, true);
        admissionChanged(OrderEntryGate.GLOBAL);
    }

    /** Null when the restored time agrees with the sessions, the log time and the global gate of the image. */
    private String noMatchingBreach() {
        if (noMatchingSince < 0 || noMatchingSince > Math.max(1L, lastLogTime)) {
            return "since " + noMatchingSince + " at log time " + lastLogTime;
        }
        if (!configured()) {
            return noMatchingSince == 0 ? null : "since " + noMatchingSince + " before any CoreConfig";
        }
        if (bothRegistered() != (noMatchingSince == 0)) {
            return "since " + noMatchingSince + " with " + sessions.registeredCount(SessionClass.FORWARDER) + " forwarders and "
                    + sessions.registeredCount(SessionClass.BRIDGE) + " bridges registered";
        }
        return gate.has(OrderEntryGate.GLOBAL, GateReason.NO_MATCHING)
                && (noMatchingSince == 0 || noMatchingDeadline() > lastLogTime)
                ? "the global gate is closed for it, since " + noMatchingSince + " at log time " + lastLogTime : null;
    }

    private boolean neverGiven(final long orderId) {
        return orders.orders().get(orderId) == null && startCheck.neverGiven(orderId, nextOrderId);
    }

    /** Judged before every other rule of an entry whose turn it is: does it name an order of a lost part? */
    private boolean provesUnknownOrder(final long journalSeq, final long orderId) {
        if (!neverGiven(orderId)) {
            return false;
        }
        coreBehind(CoreBehindCause.UNKNOWN_ORDER, journalSeq, orderId);
        return true;
    }

    /**
     * The match engine journals the trades of a command before its outcome. So the first word about a lost stop child or a
     * lost amend is a trade on a leg that no command of this core can have made.
     */
    private boolean provesUnknownLeg(final long journalSeq, final long orderId, final long legId) {
        if (!orders.legOfNoCommand(orderId, legId)) {
            return false;
        }
        coreBehind(CoreBehindCause.NEWER_ATTEMPT, journalSeq, orderId);
        return true;
    }

    // ---- the hold and the seal of the whole exchange ----

    private final ExchangeHold hold = new ExchangeHold();
    private final ExchangeHoldView holdView = new HoldView();
    private static final int NOT_HELD = -1;

    public ExchangeHold hold() {
        return hold;
    }

    /** The view the sink gets, live. */
    public ExchangeHoldView holdView() {
        return holdView;
    }

    private CoreRejectReason heldReason() {
        return hold.sealed() ? CoreRejectReason.EXCHANGE_SEALED : CoreRejectReason.EXCHANGE_HELD;
    }

    private RejectReason heldMoneyReason() {
        return hold.sealed() ? RejectReason.EXCHANGE_SEALED : RejectReason.EXCHANGE_HELD;
    }

    /** Why a held or sealed exchange refuses an order command, or null. */
    public CoreRejectReason orderRefusal() {
        if (hold.open()) {
            return null;
        }
        hold.countRefused();
        return heldReason();
    }

    /**
     * {@link HoldRules} for one command: true when it was refused or dropped here, and nothing else may happen. The
     * demuxer asks before it decodes a command, and the engine's own entry points ask again for every other caller.
     */
    public boolean refusedByHold(final int templateId, final long correlationId, final long timestamp) {
        switch (HoldRules.verdict(hold.state(), templateId)) {
            case SERVE:
            case ENGINE:
                return false;
            case DROP:
                hold.countDropped();
                return true;
            default:
                break;
        }
        observeLogTime(timestamp);
        hold.countRefused();
        if (HoldRules.answeredByAdminAck(templateId)) {
            sink.onAdminAck(correlationId, templateId, AdminResult.REJECTED, heldReason().code(), 0L);
        } else {
            sink.onOrderReject(correlationId, 0L, 0L, 0L, 0L, 0, templateId, heldReason(), 255, 0L, lastLogTime);
        }
        return true;
    }

    /** An entry of the match engine after the seal: nothing is read from it, the cursor stays. */
    private boolean droppedBySeal() {
        if (!hold.sealed()) {
            return false;
        }
        hold.countDropped();
        return true;
    }

    /**
     * ExchangeHold (87), ADMIN. HOLD is taken in every state of a recorded exchange, a closed gate, an open start check,
     * CORE_BEHIND and a stopped feed included. LIFT leaves the global gate closed with ADMIN, so customers can cancel
     * before an operator opens it. The time of the hold does not count for the remembered request ids: a command that is
     * repeated after it is still known. What expired meanwhile ends in the entry of the lift, before a forwarder can ask for
     * it, and a command without an answer whose order was cancelled or is over is forgotten at the match engine, not given.
     */
    public void applyExchangeHold(final long correlationId, final boolean lift, final String restoreId, final long timestamp) {
        if (refuseUnconfigured()) {
            return;
        }
        observeLogTime(timestamp);
        if (!ExchangeHold.validId(restoreId)) {
            ackHold(correlationId, 87, AdminResult.REJECTED, CoreRejectReason.INVALID, 0L);
            return;
        }
        if (hold.sealed()) {
            ackHold(correlationId, 87, AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED, 0L);
            return;
        }
        final boolean same = hold.held() && hold.restoreId().equals(restoreId);
        final boolean lifted = hold.lastLiftedRestoreId().equals(restoreId);
        if (lift ? hold.open() && lifted : same) {
            ackHold(correlationId, 87, AdminResult.DUPLICATE, CoreRejectReason.NONE, 0L);
            return;
        }
        if (lift ? !same : hold.held() || lifted) {
            ackHold(correlationId, 87, AdminResult.REJECTED,
                    !lift && hold.held() ? CoreRejectReason.EXCHANGE_HELD : CoreRejectReason.HOLD_MISMATCH, 0L);
            return;
        }
        if (lift) {
            orders.keepRequestsFor(Math.max(0L, lastLogTime - hold.heldAt()));
            hold.lift();
            gate.addReason(OrderEntryGate.GLOBAL, GateReason.ADMIN);
        } else {
            hold.hold(restoreId, lastLogTime, logPosition, journalSeq);
        }
        holdChanged(correlationId, 87);
        if (lift) {
            endAllDue();
            orders.forgetCancelledCommands();
        }
    }

    /** ExchangeSeal (88), ADMIN: the end of a held exchange. */
    public void applyExchangeSeal(final long correlationId, final String restoreId, final String successorBranch,
                                  final long expectedMoneySeq, final int acceptedMissing, final long timestamp) {
        if (refuseUnconfigured()) {
            return;
        }
        observeLogTime(timestamp);
        if (hold.sealed()) {
            final boolean same = hold.restoreId().equals(restoreId) && hold.successorBranch().equals(successorBranch)
                    && hold.sealedMoneySeq() == expectedMoneySeq && hold.acceptedMissing() == acceptedMissing;
            ackHold(correlationId, 88, same ? AdminResult.DUPLICATE : AdminResult.REJECTED,
                    same ? CoreRejectReason.NONE : CoreRejectReason.EXCHANGE_SEALED, 0L);
            return;
        }
        final int missing = missing();
        final CoreRejectReason refused = hold.open() || !hold.restoreId().equals(restoreId) ? CoreRejectReason.HOLD_MISMATCH
                : !ExchangeHold.validId(successorBranch) ? CoreRejectReason.INVALID
                : expectedMoneySeq != journalSeq ? CoreRejectReason.MONEY_MOVED
                : acceptedMissing != missing ? CoreRejectReason.SEAL_NOT_READY : null;
        if (refused != null) {
            ackHold(correlationId, 88, AdminResult.REJECTED, refused,
                    refused == CoreRejectReason.SEAL_NOT_READY ? missing : 0L);
            return;
        }
        hold.seal(successorBranch, missing, lastLogTime, logPosition, journalSeq, feed.lastAppliedJournalSeq());
        holdChanged(correlationId, 88);
    }

    private void ackHold(final long correlationId, final int templateId, final AdminResult result, final CoreRejectReason reason,
                         final long detail) {
        sink.onAdminAck(correlationId, templateId, result, reason.code(), detail);
    }

    /** One entry: the gate reasons follow the state, the answer, the state for everybody, then what the gate moves. */
    private void holdChanged(final long correlationId, final int templateId) {
        setGlobal(GateReason.EXCHANGE_HELD, hold.held());
        setGlobal(GateReason.EXCHANGE_SEALED, hold.sealed());
        LOG.warn("EXCHANGE %s: restoreId=%s successorBranch=%s lastLifted=%s journalSeq=%d feedCursor=%d missing=0x%s",
                hold.state(), hold.restoreId(), hold.successorBranch(), hold.lastLiftedRestoreId(), journalSeq,
                feed.lastAppliedJournalSeq(), Integer.toHexString(missing()));
        ackHold(correlationId, templateId, AdminResult.ACCEPTED, CoreRejectReason.NONE, 0L);
        sink.onExchangeHoldState(0L, holdView, logPosition, false);
        admissionChanged(OrderEntryGate.GLOBAL);
    }

    /** RequestExchangeHold (89), ORIGIN-only reply, read-only, served also before a CoreConfig. */
    public void requestExchangeHold(final long correlationId) {
        sink.onExchangeHoldState(correlationId, holdView, logPosition, true);
    }

    /**
     * What a complete end still lacks. The match engine journals the trades of a command before its outcome, and a command
     * the core closed at its first trade has minted a release in the same entry, which is confirmed after the command. So
     * without a pending command and without a pending release every trade of every command this core sent is booked.
     * Entries the match engine reported and the feed has not read count like an open start check, also when none is open:
     * they can hold a trade, or prove that this core lost something, and after a seal nobody reads them any more.
     */
    private int missing() {
        return (orders.pendingCommands() != 0 ? ExchangeHoldView.MISSING_COMMANDS : 0)
                | (orders.pendingReleases() != 0 ? ExchangeHoldView.MISSING_RELEASES : 0)
                | (startCheck.openChecks() != 0 || startCheck.unreadHead() != 0 ? ExchangeHoldView.MISSING_START_CHECK : 0)
                | (startCheck.behind() ? ExchangeHoldView.MISSING_CORE_BEHIND : 0)
                | (feed.latched() ? ExchangeHoldView.MISSING_FEED_HALTED : 0)
                | (journalEnabled ? 0 : ExchangeHoldView.MISSING_MONEY_JOURNAL_OFF);
    }

    /** {@link #missing} of a held exchange before an entry, for {@link #announceMissing}. */
    public int heldMissing() {
        return hold.held() ? missing() : NOT_HELD;
    }

    /** After the entry: tell everybody when it changed what a held exchange still lacks. */
    public void announceMissing(final int before) {
        if (before != NOT_HELD && hold.held() && missing() != before) {
            sink.onExchangeHoldState(0L, holdView, logPosition, false);
        }
    }

    private String holdBreach() {
        if (gate.has(OrderEntryGate.GLOBAL, GateReason.EXCHANGE_HELD) != hold.held()
                || gate.has(OrderEntryGate.GLOBAL, GateReason.EXCHANGE_SEALED) != hold.sealed()) {
            return hold.state() + " with the global gate reasons 0x" + Integer.toHexString(gate.reasons(OrderEntryGate.GLOBAL));
        }
        return hold.restoreBreach(lastLogTime, journalSeq, feed.lastAppliedJournalSeq());
    }

    private final class HoldView implements ExchangeHoldView {
        @Override public com.openexchange.core.domain.ExchangeState state() { return hold.state(); }
        @Override public String restoreId() { return hold.restoreId(); }
        @Override public String lastLiftedRestoreId() { return hold.lastLiftedRestoreId(); }
        @Override public String successorBranch() { return hold.successorBranch(); }
        @Override public long heldAtUs() { return hold.open() ? 0L : clusterTime.toMicros(hold.heldAt()); }
        @Override public long heldLogPosition() { return hold.heldLogPosition(); }
        @Override public long heldMoneySeq() { return hold.heldMoneySeq(); }
        @Override public long sealedAtUs() { return hold.sealed() ? clusterTime.toMicros(hold.sealedAt()) : 0L; }
        @Override public long sealedLogPosition() { return hold.sealedLogPosition(); }
        @Override public long sealedMoneySeq() { return hold.sealedMoneySeq(); }
        @Override public long moneySeq() { return journalSeq; }
        @Override public long feedCursor() { return feed.lastAppliedJournalSeq(); }
        @Override public int pendingCommands() { return (int) orders.pendingCommands(); }
        @Override public int pendingReleases() { return orders.pendingReleases(); }
        @Override public int missing() { return CoreEngine.this.missing(); }
        @Override public int acceptedMissing() { return hold.acceptedMissing(); }
    }

    // ---- hold and gate effects owned by the order lifecycle (single release owner) ----

    /**
     * Release {@code amount} of the order's hold back to available ({@code amount < 0} = everything left) and
     * publish the balance line. Returns the amount actually released (0 when there is no such hold).
     */
    public long releaseOrderHold(long userId, long orderId, long amount) {
        final Account a = accounts.get(userId);
        if (a == null) {
            return 0L;
        }
        final int assetId = a.holdAssetId(orderId);
        if (assetId < 0) {
            return 0L;
        }
        final long released = a.release(orderId, amount);
        sink.onBalanceUpdate(userId, assetId, a.available(assetId), a.locked(assetId));
        return released;
    }

    /** An internal gate transition (no AdminAck): MeCommandOutcome CAPACITY, bridge halt, apply fault. */
    public void suspendGateInternally(int marketId, GateReason reason) {
        if (refuseUnconfigured()) {
            return;
        }
        // D4: add the bit, AdmissionState only when it is new
        if (gate.addReason(marketId, reason)) {
            admissionChanged(marketId);
        }
    }

    public CoreEventSink eventSink() {
        return sink;
    }

    /** The service sets this before dispatching a log entry; control egress carries it as an ordering key. */
    public void setLogPosition(long position) {
        this.logPosition = position;
        ledgerChanges.at(position);
    }

    public long getLogPosition() {
        return logPosition;
    }

    public long getUnauthorisedCount() {
        return unauthorisedCount;
    }

    /**
     * A command refused before any mutation for a session-authority reason (class mismatch, foreign user,
     * unregistered session), or a deposit to a user id that is not positive: a deterministic ORIGIN
     * reject naming the template, never a fence event.
     */
    public void rejectUnauthorised(int refTemplateId, long correlationId, long userId, CoreRejectReason reason, long detail) {
        unauthorisedCount++;
        sink.onOrderReject(correlationId, 0L, 0L, userId, 0L, 0, refTemplateId, reason, 255, detail, lastLogTime);
    }

    /**
     * A frame the ingress gate refused before any decode (a foreign schema, a version outside the range or above the
     * ceiling, an unknown template, a frame not exactly its version's layout): the ORIGIN {@code OrderReject{INVALID}}
     * naming the template, {@code detail} the refused value. Egress only: no counter, no state, nothing applied.
     */
    public void rejectFrame(int refTemplateId, long correlationId, long detail) {
        sink.onOrderReject(correlationId, 0L, 0L, 0L, 0L, 0, refTemplateId, CoreRejectReason.INVALID, 255, detail,
                lastLogTime);
    }

    /**
     * RegisterSession (replicated): assert the class, require resumable, record the declaration; reply
     * AdminAck plus the global gate state so a gateway learns admission at connect.
     *
     * @return the registration outcome (the service closes the session on REJECTED)
     */
    public SessionRegistry.Registration applyRegisterSession(long sessionId, long correlationId, SessionClass assertedClass,
                                                              int channelMask, boolean resumable, int readerKind,
                                                              long identity, long sourceEpoch, long timestamp) {
        observeLogTime(timestamp);
        if (feed.boundMeEpoch() != 0 && sourceEpoch != 0 && sourceEpoch != feed.boundMeEpoch()) {
            // A FORWARDER/BRIDGE declaring another ME epoch after the bind; the registry is not called
            final SessionAuthority a = sessions.get(sessionId);
            if (a != null && (a.sessionClass() == SessionClass.FORWARDER || a.sessionClass() == SessionClass.BRIDGE)) {
                final SessionRegistry.Registration refused =
                        new SessionRegistry.Registration(AdminResult.REJECTED, CoreRejectReason.INVALID, false);
                sink.onAdminAck(correlationId, 80, refused.result(), refused.reason().code(), 0L);
                return refused;
            }
        }
        // One live BRIDGE session per identity
        final SessionRegistry.Registration r = sessions.register(sessionId, assertedClass, channelMask, resumable,
                readerKind, identity, sourceEpoch);
        sink.onAdminAck(correlationId, 80, r.result(), r.reason().code(), 0L);
        sessionLog.registered(sessions.get(sessionId), sessionId, assertedClass, identity, r);
        matchingChanged(assertedClass);
        if (r.result() != AdminResult.REJECTED) {
            emitAdmission(OrderEntryGate.GLOBAL, true);
            if ((channelMask & CONTROL_CHANNEL) != 0 || assertedClass == SessionClass.PROJECTOR) {
                emitStartCheck(true);
            }
        }
        return r;
    }

    /** EgressChannels.control. */
    private static final int CONTROL_CHANNEL = 1 << 6;

    // ---- the ME feed ----

    private final FeedState feed = new FeedState();
    private final EntryDigest entryDigest = new EntryDigest();

    private static final int V_APPLY = 0;
    private static final int V_DUPLICATE = 1;
    private static final int V_REFUSED = 2;
    private static final int L_WRITE = 0;
    private static final int L_MERGE = 1;
    private static final int L_SUPPRESS = 2;
    private static final long MAX_LEDGER_CAPACITY = (1L << 31) - 1;
    private static final int MIN_WIRE = 12;
    private static final int MAX_WIRE = 65534;
    private com.openexchange.core.application.engine.config.MatchBehaviours matchBehaviours =
            com.openexchange.core.application.engine.config.MatchBehaviours.CURRENT;

    /** The match behaviours this build follows, as a bitmask (the {@code core_followed_match_behaviors} gauge). */
    public long followedMatchBehaviours() {
        return matchBehaviours.bitmask();
    }

    /** Test seam: a build that knows other match behaviours. */
    public void useMatchBehaviours(final com.openexchange.core.application.engine.config.MatchBehaviours behaviours) {
        this.matchBehaviours = behaviours;
    }

    /** The replicated feed view (all zero before the bind). */
    public FeedState feed() {
        return feed;
    }

    private final CoreMetricsView metricsView = new CoreMetricsView(this);

    /** Read-only plain longs (feed + order) for the {@code OrderEngineMetrics} registrar. */
    public CoreMetricsView metricsView() {
        return metricsView;
    }

    /**
     * A CoreConfig is recorded. Before it no behaviour runs: the demuxer
     * refuses every money and order command, and the engine's own entry points refuse them too (nothing moves).
     */
    public boolean configured() {
        return coreConfig.configured();
    }

    /** Money and order commands refused because no CoreConfig is recorded yet. Node-local. */
    private long unconfiguredRefusedCount;

    public long unconfiguredRefusedCount() {
        return unconfiguredRefusedCount;
    }

    /**
     * The engine-side belt of the no-config rule: true (and counted) when no CoreConfig is recorded, so the caller
     * returns before anything moves. The demuxer refuses these commands earlier with a reply; this guard covers every
     * other caller of the engine.
     */
    public boolean refuseUnconfigured() {
        if (coreConfig.configured()) {
            return false;
        }
        unconfiguredRefusedCount++;
        return true;
    }

    /** MeJournalTrade 61. Returns true on APPLY and DUPLICATE, false on REFUSE (a 62 batch stops at the first false). */
    public boolean onMeTrade(long egressSeq, long journalSeq, long tradeId, int marketId, long takerLegId, long takerUserId,
                             long makerLegId, long makerUserId, long price, long quantity, boolean takerIsBuy, long meTimestamp,
                             long takerOmsOrderId, long makerOmsOrderId, long meEpoch, long timestamp) {
        return onMeTradeEntry(61, egressSeq, journalSeq, tradeId, marketId, takerLegId, takerUserId, makerLegId, makerUserId,
                price, quantity, takerIsBuy, meTimestamp, takerOmsOrderId, makerOmsOrderId, meEpoch, timestamp);
    }

    /** One 61, or one 62 entry ({@code templateId} names which, for the duplicate counter). */
    public boolean onMeTradeEntry(int templateId, long egressSeq, long journalSeq, long tradeId, int marketId, long takerLegId,
                                  long takerUserId, long makerLegId, long makerUserId, long price, long quantity, boolean takerIsBuy,
                                  long meTimestamp, long takerOmsOrderId, long makerOmsOrderId, long meEpoch, long timestamp) {
        orders.meCause().trade(meEpoch, journalSeq, egressSeq, meTimestamp, takerOmsOrderId, makerOmsOrderId);
        try {
            return onMeTradeEntryCaused(templateId, egressSeq, journalSeq, tradeId, marketId, takerLegId, takerUserId,
                    makerLegId, makerUserId, price, quantity, takerIsBuy, meTimestamp, takerOmsOrderId,
                    makerOmsOrderId, meEpoch, timestamp);
        } finally {
            orders.meCause().clear();
        }
    }

    private boolean onMeTradeEntryCaused(int templateId, long egressSeq, long journalSeq, long tradeId, int marketId, long takerLegId,
                                  long takerUserId, long makerLegId, long makerUserId, long price, long quantity, boolean takerIsBuy,
                                  long meTimestamp, long takerOmsOrderId, long makerOmsOrderId, long meEpoch, long timestamp) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        observeLogTime(timestamp);
        final long digest = tradeDigest(entryDigest, egressSeq, journalSeq, tradeId, marketId, takerLegId, takerUserId, makerLegId,
                makerUserId, price, quantity, takerIsBuy, meTimestamp, takerOmsOrderId, makerOmsOrderId, meEpoch);
        final int verdict = admit(templateId, journalSeq, meEpoch, egressSeq, tradeId, marketId, digest, false);
        if (verdict != V_APPLY) {
            return verdict == V_DUPLICATE;
        }
        if (provesUnknownOrder(journalSeq, takerOmsOrderId) || provesUnknownOrder(journalSeq, makerOmsOrderId)
                || provesUnknownLeg(journalSeq, takerOmsOrderId, takerLegId)
                || provesUnknownLeg(journalSeq, makerOmsOrderId, makerLegId)) {
            return false;
        }
        // 3.4: the second invariant (dense tradeId) and the apply; a refusal latches SETTLE_REFUSED, skip s,
        // latchTradeId = L + 1 (never the frame's tradeId, review 2 BLOCKER-A)
        final long nextTradeId = lastAppliedTradeId + 1;
        if (!orders.applyTradeV3(journalSeq, egressSeq, tradeId, marketId, takerLegId, takerUserId, makerLegId, makerUserId,
                price, quantity, takerIsBuy, meTimestamp, takerOmsOrderId, makerOmsOrderId, meEpoch, timestamp)) {
            feed.countSettleRefused();
            if (feed.latchSkipSeq() != journalSeq) { // the bridge sends a refused entry again and again
                LOG.error("MATCH TRADE REFUSED: journalSeq %d tradeId %d marketId %d: taker user %d order %d, maker user %d order %d,"
                        + " taker %s, price %d quantity %d; the feed stops here. Lock both accounts before anybody skips it",
                        journalSeq, tradeId, marketId, takerUserId, takerOmsOrderId, makerUserId, makerOmsOrderId,
                        takerIsBuy ? "buys" : "sells", price, quantity);
            }
            latch(FeedHaltReason.SETTLE_REFUSED, journalSeq, journalSeq, journalSeq, nextTradeId, 0L, 0L, tradeId);
            return false;
        }
        commit(journalSeq, egressSeq, digest);
        return true;
    }

    /** MeJournalTerminal 63. */
    public boolean onMeTerminal(long egressSeq, long journalSeq, long legId, long userId, int marketId, int statusCode,
                                int meRejectReason, long meTimestamp, long omsOrderId, long meEpoch, long timestamp) {
        orders.meCause().record(meEpoch, journalSeq, egressSeq, meTimestamp);
        try {
            return onMeTerminalCaused(egressSeq, journalSeq, legId, userId, marketId, statusCode, meRejectReason,
                    meTimestamp, omsOrderId, meEpoch, timestamp);
        } finally {
            orders.meCause().clear();
        }
    }

    private boolean onMeTerminalCaused(long egressSeq, long journalSeq, long legId, long userId, int marketId, int statusCode,
                                int meRejectReason, long meTimestamp, long omsOrderId, long meEpoch, long timestamp) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        observeLogTime(timestamp);
        final long digest = terminalDigest(entryDigest, egressSeq, journalSeq, legId, userId, marketId, statusCode, meRejectReason,
                meTimestamp, omsOrderId, meEpoch);
        final int verdict = admit(63, journalSeq, meEpoch, egressSeq, 0L, marketId, digest, false);
        if (verdict != V_APPLY) {
            return verdict == V_DUPLICATE;
        }
        if (provesUnknownOrder(journalSeq, omsOrderId)) {
            return false;
        }
        orders.applyTerminal(egressSeq, legId, userId, marketId, statusCode, meTimestamp, omsOrderId, meEpoch, timestamp,
                meRejectReason);
        commit(journalSeq, egressSeq, digest);
        return true;
    }

    private final MeOutcomeView s7Outcome = new MeOutcomeView();
    private final MeReleaseView s7Release = new MeReleaseView();

    /**
     * MeCommandOutcome 64, the signature: the view form with the section 2 defaults for the 64 tail.
     */
    public boolean onMeOutcome(long egressSeq, long journalSeq, long commandIdHigh, long commandIdLow, long userId,
                               long omsOrderId, long oldOrderId, long price, long quantity, long budget, int marketId,
                               int commandKind, int result, long legId, int reason, boolean oldCancelled, long meTimestamp,
                               long meEpoch, long timestamp) {
        orders.meCause().record(meEpoch, journalSeq, egressSeq, meTimestamp);
        try {
            return onMeOutcomeCaused(egressSeq, journalSeq, commandIdHigh, commandIdLow, userId, omsOrderId,
                    oldOrderId, price, quantity, budget, marketId, commandKind, result, legId, reason, oldCancelled,
                    meTimestamp, meEpoch, timestamp);
        } finally {
            orders.meCause().clear();
        }
    }

    private boolean onMeOutcomeCaused(long egressSeq, long journalSeq, long commandIdHigh, long commandIdLow, long userId,
                               long omsOrderId, long oldOrderId, long price, long quantity, long budget, int marketId,
                               int commandKind, int result, long legId, int reason, boolean oldCancelled, long meTimestamp,
                               long meEpoch, long timestamp) {
        return onMeOutcome(orders.outcomeWithDefaults(s7Outcome, egressSeq, journalSeq, commandIdHigh, commandIdLow, userId,
                omsOrderId, oldOrderId, price, quantity, budget, marketId, commandKind, result, legId, reason, oldCancelled,
                meTimestamp, meEpoch), timestamp);
    }

    /**
     * MeCommandOutcome 64 with every field: D1 admission with the widened digest (3.10 item 2), then the tables.
     */
    public boolean onMeOutcome(final MeOutcomeView v, final long timestamp) {
        orders.meCause().record(v.meEpoch, v.journalSeq, v.egressSeq, v.meTimestamp);
        try {
            return onMeOutcomeViewCaused(v, timestamp);
        } finally {
            orders.meCause().clear();
        }
    }

    private boolean onMeOutcomeViewCaused(final MeOutcomeView v, final long timestamp) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        observeLogTime(timestamp);
        final long digest = outcomeDigest(entryDigest, v);
        final int verdict = admit(64, v.journalSeq, v.meEpoch, v.egressSeq, 0L, v.marketId, digest, false);
        if (verdict != V_APPLY) {
            return verdict == V_DUPLICATE;
        }
        if (provesUnknownOrder(v.journalSeq, v.commandIdHigh)) {
            return false;
        }
        if (orders.aheadOfUs(v)) {
            coreBehind(CoreBehindCause.NEWER_ATTEMPT, v.journalSeq, v.commandIdHigh);
            return false;
        }
        orders.applyOutcomeV3(v, timestamp);
        commit(v.journalSeq, v.egressSeq, digest);
        return true;
    }

    /**
     * MeCommandRelease 67, the signature: {@code releaseSeq 0}, {@code ledgerSize = meLedgerSize},
     * {@code ledgerCapacity = meLedgerCapacity}, {@code tombstoneRanges 0}, no entries.
     */
    public boolean onMeRelease(long egressSeq, long journalSeq, long meEpoch, long timestamp) {
        final MeReleaseView v = s7Release.reset();
        v.egressSeq = egressSeq;
        v.journalSeq = journalSeq;
        v.meEpoch = meEpoch;
        v.ledgerSize = orders.meLedgerSize();
        v.ledgerCapacity = feed.meLedgerCapacity();
        return onMeRelease(v, timestamp);
    }

    /** MeCommandRelease 67: D1 with the widened digest, then the content against the backlog. */
    public boolean onMeRelease(final MeReleaseView v, final long timestamp) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        observeLogTime(timestamp);
        final long digest = releaseDigest(v);
        final int verdict = admit(67, v.journalSeq, v.meEpoch, v.egressSeq, 0L, 0, digest, false);
        if (verdict != V_APPLY) {
            return verdict == V_DUPLICATE;
        }
        final long unsent = orders.releaseOfNoCommand(v);
        if (unsent != 0L) {
            coreBehind(CoreBehindCause.NEWER_ATTEMPT, v.journalSeq, unsent);
            return false;
        }
        orders.applyReleaseV3(v, timestamp);
        commit(v.journalSeq, v.egressSeq, digest);
        return true;
    }

    /**
     * MeEngineConfig 68 (D2 row 1 and 4.2): the FRESH record at journalSeq 1 binds the epoch (trust on first use),
     * is applied and committed, then every FORWARDER/BRIDGE registration with a foreign sourceEpoch is revoked (10.2);
     * later records must be valid BUMPs or SWITCHes.
     */
    public boolean onMeEngineConfig(long egressSeq, long journalSeq, long meEpoch, long configVersion, long behaviorVersion,
                                    long ledgerCapacity, int maxWireVersion, ConfigDecision decision, long timestamp,
                                    LongConsumer revokedSession) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        final boolean values = configVersion >= 1 && behaviorVersion >= 2 && ledgerCapacity >= 1
                && ledgerCapacity <= MAX_LEDGER_CAPACITY && maxWireVersion >= MIN_WIRE && maxWireVersion <= MAX_WIRE;
        final long digest = configDigest(egressSeq, journalSeq, meEpoch, configVersion, behaviorVersion, ledgerCapacity,
                maxWireVersion, decision);
        // D2 row 1 with the 3.8 belt: the epoch must be the recorded genesisId (meEpoch := genesisId), so a core
        // re-genesised without its ME never binds the old ME's retained FRESH (4.4, review 2 NOTE-I)
        final boolean fresh = feed.boundMeEpoch() == 0 && journalSeq == 1 && meEpoch > 0
                && decision == ConfigDecision.FRESH && values && meEpoch == coreConfig.recorded().genesisId
                && !startCheck.behind();
        // 4.2 (bound, s >= 2): a BUMP of the record the ME journaled before keeps its behaviour, a SWITCH moves it exactly
        // one step up; every other rule is the same. The record comes before the first outcome of the new behaviour, so
        // from here on an outcome must carry the new one.
        final boolean switched = decision == ConfigDecision.SWITCH && behaviorVersion == feed.meBehaviorVersion() + 1;
        final boolean step = values && (switched || (decision == ConfigDecision.BUMP
                && behaviorVersion == feed.meBehaviorVersion())) && configVersion > feed.meConfigVersion()
                && ledgerCapacity == feed.meLedgerCapacity() && maxWireVersion >= feed.meMaxWireVersion();
        // A behaviour that begins here, the first one or the next, is judged by the build that leads the term, so that no
        // two members judge one entry differently: a build that cannot know the answer stops before anything changes
        final var known = matchBehaviours.judge(behaviorVersion, coreConfig.termLevel());
        if (known == com.openexchange.core.application.engine.config.MatchBehaviours.Verdict.STOP
                && (fresh || (step && switched && isNext(journalSeq, meEpoch, egressSeq)))) {
            LOG.error("CORE-CONFIG CRITICAL: match behaviour %d at journalSeq %d is not known to this build and the term's"
                    + " leader is a newer one; this build cannot follow the log (exiting)", behaviorVersion, journalSeq);
            configFailFast.run();
            return false; // a stop that returns (tests): nothing changed
        }
        final boolean agreed = known == com.openexchange.core.application.engine.config.MatchBehaviours.Verdict.ACCEPT;
        observeLogTime(timestamp);
        if (fresh && !agreed) {
            latch(FeedHaltReason.SOURCE_SCHEMA, 1L, 1L, 0L, 0L, 0L, 0L, 0L);
            return false;
        }
        if (fresh) {
            feed.bind(meEpoch);
            feed.recordMeConfig(configVersion, behaviorVersion, ledgerCapacity, maxWireVersion);
            commit(journalSeq, egressSeq, digest);
            feed.countEpochRevoked(sessions.revokeForeignEpoch(meEpoch, revokedSession));
            matchingChanged(null);
            configApplied(timestamp); // the ME binding is replicated config
            return true;
        }
        final int verdict = admit(68, journalSeq, meEpoch, egressSeq, 0L, 0, digest, decision == ConfigDecision.FRESH);
        if (verdict != V_APPLY) {
            return verdict == V_DUPLICATE;
        }
        if (!step || (switched && !agreed)) {
            latch(FeedHaltReason.SOURCE_SCHEMA, journalSeq, journalSeq, journalSeq, 0L, 0L, 0L, 0L);
            return false;
        }
        feed.recordMeConfig(configVersion, behaviorVersion, ledgerCapacity, maxWireVersion);
        commit(journalSeq, egressSeq, digest);
        configApplied(timestamp);
        return true;
    }

    /**
     * MeMarketAdded 69: the match engine built the book of a market. When it is the market this core added and waits for,
     * with the same row, BOOK_PENDING goes and an operator can open the market. Any other content closes a recorded market,
     * also an open one, with BOOK_PENDING and ADMIN: a later matching report ends BOOK_PENDING only, and an operator who
     * has looked at it opens the market. The feed goes on, because the other markets are not concerned. While a start
     * check is open it is the proof of a lost log tail instead: the match engine gets the row from this core only.
     */
    public boolean onMeMarketAdded(final long egressSeq, final long journalSeq, final long meEpoch, final long configVersion,
                                   final int marketId, final String symbol, final long minPrice, final long maxPrice,
                                   final long tickSize, final long timestamp) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        observeLogTime(timestamp);
        final long digest = marketDigest(egressSeq, journalSeq, meEpoch, configVersion, marketId, symbol, minPrice, maxPrice,
                tickSize);
        final int verdict = admit(69, journalSeq, meEpoch, egressSeq, 0L, marketId, digest, false);
        if (verdict != V_APPLY) {
            return verdict == V_DUPLICATE;
        }
        final MarketDef row = coreConfig.market(marketId);
        final boolean same = row != null && row.symbol().equals(symbol) && row.minPrice() == minPrice
                && row.maxPrice() == maxPrice && row.tickSize() == tickSize;
        if (!same && startCheck.openChecks() != 0) {
            logMarketRows(journalSeq, marketId, symbol, minPrice, maxPrice, tickSize, row);
            coreBehind(CoreBehindCause.UNKNOWN_MARKET, journalSeq, 0L);
            return false;
        }
        if (configVersion <= feed.meConfigVersion()) {
            latch(FeedHaltReason.SOURCE_SCHEMA, journalSeq, journalSeq, journalSeq, 0L, 0L, 0L, 0L);
            return false;
        }
        feed.recordMeConfig(configVersion, feed.meBehaviorVersion(), feed.meLedgerCapacity(), feed.meMaxWireVersion());
        if (same && gate.has(marketId, GateReason.BOOK_PENDING)) {
            clearGateInternally(marketId, GateReason.BOOK_PENDING);
        } else {
            feed.countMarketMismatch();
            logMarketRows(journalSeq, marketId, symbol, minPrice, maxPrice, tickSize, row);
            if (row != null) {
                final boolean pending = gate.addReason(marketId, GateReason.BOOK_PENDING);
                if (gate.addReason(marketId, GateReason.ADMIN) || pending) {
                    admissionChanged(marketId);
                }
            }
        }
        commit(journalSeq, egressSeq, digest);
        configApplied(timestamp);
        return true;
    }

    private static void logMarketRows(final long journalSeq, final int marketId, final String symbol, final long minPrice,
                                      final long maxPrice, final long tickSize, final MarketDef row) {
        LOG.error("MATCH MARKET not the one this core waits for: journalSeq=%d marketId=%d: match has symbol=%s minPrice=%d"
                + " maxPrice=%d tickSize=%d, core has %s", journalSeq, marketId, symbol, minPrice, maxPrice, tickSize, row);
    }

    /**
     * 5.4: a feed frame that passed the header, bounds and class gates but failed a value range. Returns true
     * when the frame latched (rows 1 and 2): a 62 batch stops there. {@code rawTradeId} is diagnostic only.
     */
    public boolean onFeedPoison(int templateId, long journalSeq, long meEpoch, long rawTradeId, long timestamp) {
        if (refuseUnconfigured() || droppedBySeal()) {
            return false;
        }
        // no observeLogTime: a frame that failed its value ranges is decode poison, it leaves no trace but the latch (5.4)
        // or, at an applied journalSeq, the count of differing duplicates
        final long bound = feed.boundMeEpoch();
        if (refusedFromLane(journalSeq, meEpoch, rawTradeId, 0)) {
            return true;
        }
        if (bound == 0 && journalSeq == 1 && !startCheck.behind()) {
            latch(FeedHaltReason.SOURCE_SCHEMA, 1L, 1L, 0L, 0L, 0L, 0L, rawTradeId);
            return true;
        }
        if (bound != 0 && meEpoch == bound && journalSeq == feed.lastAppliedJournalSeq() + 1 && !startCheck.behind()) {
            final long tradeId = templateId == 61 || templateId == 62 ? lastAppliedTradeId + 1 : 0L;
            latch(FeedHaltReason.SOURCE_SCHEMA, journalSeq, journalSeq, journalSeq, tradeId, 0L, 0L, rawTradeId);
            return true;
        }
        feed.countSourceSchema(); // a corrupt duplicate or gap entry does not stall the cursor
        if (bound != 0 && meEpoch == bound && feed.appliedDigest(journalSeq) != 0) {
            countDiffering(templateId, journalSeq, rawTradeId, 0); // what fails its value ranges was never applied there
        }
        return false;
    }

    /**
     * FeedHalt 66 (D3a), BRIDGE. A GAP writes or replaces its {@code bridgeIdentity}'s lane-halt record
     * (4R.1 rule 2); every other reason uses the single latch slot.
     */
    public void applyFeedHalt(long sessionId, long correlationId, FeedHaltReason reason, long meEpochSeen,
                              long expectedJournalSeq, long seenJournalSeq, long bridgeIdentity, long timestamp) {
        if (refuseUnconfigured() || refusedByHold(66, correlationId, timestamp)) {
            return;
        }
        observeLogTime(timestamp);
        final long c = feed.lastAppliedJournalSeq();
        final long bound = feed.boundMeEpoch();
        final boolean invalid;
        switch (reason) {
            case GAP: invalid = !(expectedJournalSeq >= 1 && expectedJournalSeq < seenJournalSeq); break;
            case EPOCH_MISMATCH: invalid = meEpochSeen == 0; break;
            case SOURCE_SCHEMA: invalid = expectedJournalSeq < 1; break;
            case SOURCE_UNBOUND:
            case SETTLE_REFUSED: invalid = false; break;
            default: invalid = true; break;
        }
        if (invalid) {
            sink.onAdminAck(correlationId, 66, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0L);
            return;
        }
        if (reason == FeedHaltReason.SOURCE_UNBOUND || reason == FeedHaltReason.SETTLE_REFUSED) {
            feed.countHaltDuplicate(); // binding and refusal are the core's judgment only
            sink.onAdminAck(correlationId, 66, AdminResult.DUPLICATE, 0, 0L);
            return;
        }
        final boolean stale = reason == FeedHaltReason.GAP ? c >= seenJournalSeq - 1
                : reason == FeedHaltReason.EPOCH_MISMATCH ? bound == 0 || meEpochSeen == bound
                : c >= expectedJournalSeq;
        if (stale) {
            feed.countHaltStale();
            sink.onAdminAck(correlationId, 66, AdminResult.DUPLICATE, 0, 0L);
            return;
        }
        if (reason == FeedHaltReason.GAP) {
            // 4R.1 rule 2: a new or changed record is ACCEPTED, an identical one DUPLICATE; a ninth identity -> overflow
            final int at = feed.recordGapHalt(bridgeIdentity, sessionId, expectedJournalSeq, seenJournalSeq, logPosition);
            if (at == FeedState.HALT_DUPLICATE) {
                feed.countHaltDuplicate();
                sink.onAdminAck(correlationId, 66, AdminResult.DUPLICATE, 0, 0L);
                return;
            }
            feed.countHaltApplied();
            sink.onAdminAck(correlationId, 66, AdminResult.ACCEPTED, 0, 0L);
            gapEffects(at, 0L);
            return;
        }
        if (feed.latchReason() == reason || latchDecision(reason, 0L) != L_WRITE) {
            if (feed.latchReason() != reason && latchDecision(reason, 0L) == L_SUPPRESS) {
                feed.countLatchSuppressed();
            }
            feed.countHaltDuplicate();
            sink.onAdminAck(correlationId, 66, AdminResult.DUPLICATE, 0, 0L);
            return;
        }
        feed.countHaltApplied();
        sink.onAdminAck(correlationId, 66, AdminResult.ACCEPTED, 0, 0L);
        final long expected = reason == FeedHaltReason.EPOCH_MISMATCH && expectedJournalSeq < 1 ? Math.max(1L, c + 1)
                : expectedJournalSeq;
        writeLatch(reason, expected, seenJournalSeq, 0L, 0L,
                reason == FeedHaltReason.EPOCH_MISMATCH ? meEpochSeen : 0L, bridgeIdentity, 0L);
    }

    /**
     * FeedLatchClear 76 (D3b, total), ADMIN. {@code 76 {GAP, 0}} clears the whole lane-halt table and the overflow
     * record and leaves the BRIDGE_HALT bit to the operator's OPEN. Skipping a refused MeMarketAdded (69) leaves its
     * market closed with BOOK_PENDING for good, because the match engine reports a book once; the other markets go on.
     */
    public void applyFeedLatchClear(long correlationId, FeedHaltReason reason, long journalSeq, long timestamp) {
        if (refuseUnconfigured() || refusedByHold(76, correlationId, timestamp)) {
            return;
        }
        observeLogTime(timestamp);
        if (startCheck.behind()) {
            sink.onAdminAck(correlationId, 76, AdminResult.REJECTED, CoreRejectReason.CORE_BEHIND.code(), 0L);
            return; // whatever it names: a skip here would drop somebody's trade
        }
        if (reason == FeedHaltReason.EPOCH_MISMATCH || reason == FeedHaltReason.SOURCE_UNBOUND || reason == FeedHaltReason.NONE
                || reason == FeedHaltReason.CORE_BEHIND) {
            sink.onAdminAck(correlationId, 76, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0L); // genesis only
            return;
        }
        if (reason == FeedHaltReason.GAP) {
            if (!feed.gapLatched()) {
                sink.onAdminAck(correlationId, 76, AdminResult.DUPLICATE, 0, 0L);
                return;
            }
            if (journalSeq != 0) {
                sink.onAdminAck(correlationId, 76, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0L); // GAP skips nothing
                return;
            }
            feed.clearGapTable();
            feed.countLatchClear();
            LOG.warn("FEED LATCH CLEAR %d: an operator cleared the open gaps at feed cursor %d; nothing is skipped",
                    correlationId, feed.lastAppliedJournalSeq());
            sink.onAdminAck(correlationId, 76, AdminResult.ACCEPTED, 0, 0L);
            sink.onOrderFault(OrderFaultKind.FEED_HALT, 0L, 0L, 0, journalSeq, 0L, logPosition);
            sink.onFeedLatchCleared(reason, journalSeq, false);
            return;
        }
        if (feed.latchReason() != reason) {
            sink.onAdminAck(correlationId, 76, AdminResult.DUPLICATE, 0, 0L);
            return;
        }
        final long skip = feed.latchSkipSeq();
        final boolean clearOnly = journalSeq == 0 && skip == 0;
        final boolean skipIt = skip != 0 && journalSeq == skip;
        final long skippedTradeId = feed.latchTradeId();
        if (!clearOnly && !skipIt) {
            sink.onAdminAck(correlationId, 76, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0L);
            return;
        }
        if (skipIt) {
            // row 5: exactly the one entry the core refused or found poisoned at c + 1, and exactly one tradeId
            feed.advanceCursorTo(journalSeq);
            feed.recordDigest(journalSeq, 0L); // content unknown: a later copy of it cannot be byte-checked
            if (skippedTradeId != 0) {
                lastAppliedTradeId = skippedTradeId;
            }
            feed.setLastSkippedJournalSeq(journalSeq);
        }
        feed.zeroLatch();
        feed.countLatchClear();
        if (skipIt) {
            LOG.warn("FEED LATCH CLEAR %d: an operator cleared %s and SKIPPED match journal entry %d, %s: this core"
                    + " never applies it", correlationId, reason, journalSeq, skippedTradeId == 0
                    ? "not a trade; it could not be read, or was a report on the match engine's settings or markets that this core refused"
                    : (reason == FeedHaltReason.SETTLE_REFUSED ? "a trade this core read and refused" : "a trade that could not be read")
                    + " (trade id " + skippedTradeId + " is used up)");
        } else {
            LOG.warn("FEED LATCH CLEAR %d: an operator cleared %s at feed cursor %d; nothing is skipped", correlationId,
                    reason, feed.lastAppliedJournalSeq());
        }
        sink.onAdminAck(correlationId, 76, AdminResult.ACCEPTED, 0, 0L);
        sink.onOrderFault(OrderFaultKind.FEED_HALT, 0L, 0L, 0, journalSeq, 0L, logPosition);
        sink.onFeedLatchCleared(reason, journalSeq, false);
        if (skipIt) {
            // the skip moved the cursor: a GAP record it reached goes. NONGAP_AWAITING_OPEN is always held here (writeLatch
            // added it, only clearAll removes it, and OPEN is refused while the slot is set), so this never opens the gate;
            // it only keeps "no record at its reach" true.
            reopen(feed.reopenAction(clearReachedRecords(journalSeq)), journalSeq);
            startCheckCursor(journalSeq);
        }
    }

    /** D4 internal clear of one engine-owned bit (ME_CAPACITY auto-clear). */
    public void clearGateInternally(int marketId, GateReason reason) {
        if (gate.clearReason(marketId, reason)) {
            admissionChanged(marketId);
        }
    }

    // ---- D1, the commit, the latch slot ----

    /** The session whose frame is being applied: its registration and its block are in the log and in the snapshot. */
    private SessionAuthority sender = SessionAuthority.TRUSTED;

    /** Set by the demuxer before every frame it applies. */
    public void sender(final SessionAuthority authority) {
        sender = authority;
    }

    private long senderIdentity() {
        return sender.isRegistered() ? sender.identity() : 0L;
    }

    /**
     * A QueryFeedPosition states the count of differing duplicates its session last saw. Only the present count ends the
     * session's block: a query that was already on its way when the difference was found carries an older one.
     */
    public void differingDuplicatesSeen(final long seen) {
        if (sender.differs() && seen == feed.duplicateMismatchCount()) {
            sender.differs(false);
            LOG.info("FEED LANE KNOWS: session %d (identity %d) has seen all %d differing duplicates; its entries are taken"
                    + " again, at logPosition=%d", sender.sessionId(), senderIdentity(), seen, logPosition);
        }
    }

    /** Whether this session is blocked and the entry would do more than be compared: refused, and nothing else moves. */
    private boolean refusedFromLane(final long s, final long m, final long tradeId, final int marketId) {
        if (!sender.differs() || (m == feed.boundMeEpoch() && s >= 1 && s <= feed.lastAppliedJournalSeq())) {
            return false;
        }
        feed.countLaneRefused();
        refuseFeed(tradeId, marketId, s, SettleRejectReason.LANE_DIFFERS, feed.duplicateMismatchCount());
        return true;
    }

    /** Node-local: the log time of the last line of {@link #countDiffering}. */
    private long differingLoggedAt;

    /** D1 (and D2 rows 2-3 for a non-binding entry while unbound). Every refusal latches through {@link #latch}. */
    private int admit(final int templateId, final long s, final long m, final long g, final long tradeId, final int marketId,
                      final long digest, final boolean freshRecord) {
        final long bound = feed.boundMeEpoch();
        final long c = feed.lastAppliedJournalSeq();
        if (refusedFromLane(s, m, tradeId, marketId)) {
            return V_REFUSED;
        }
        if (s < 1 || m <= 0) {
            latch(FeedHaltReason.SOURCE_SCHEMA, Math.max(1L, c + 1), s, 0L, 0L, 0L, 0L, tradeId); // D1 row 1, decode-grade
            return V_REFUSED;
        }
        if (startCheck.behind() && s > c) {
            feed.countCoreBehind(); // the feed stopped before the entry that proved it, and nothing starts it again
            return V_REFUSED;
        }
        if (bound == 0) {
            feed.countUnbound();
            refuseFeed(tradeId, marketId, s, SettleRejectReason.FEED_UNBOUND, 1L);
            if (s == 1) {
                latch(FeedHaltReason.SOURCE_UNBOUND, 1L, 1L, 0L, 0L, 0L, 0L, tradeId); // D2 row 2: ME content, genesis only
            } else {
                latch(FeedHaltReason.GAP, 1L, s, 0L, 0L, 0L, 0L, tradeId); // D2 row 3: a hole at 1
            }
            return V_REFUSED;
        }
        if (m != bound) {
            feed.countEpochMismatch();
            refuseFeed(tradeId, marketId, s, SettleRejectReason.ME_EPOCH_MISMATCH, bound);
            latch(FeedHaltReason.EPOCH_MISMATCH, Math.max(1L, c + 1), s, 0L, 0L, m, 0L, tradeId);
            return V_REFUSED;
        }
        if (s <= c) {
            // 3.8 (the duplicate belt): an entry at or below the cursor must byte-match what was applied there. The FRESH
            // record is kept for the epoch's life, the last DIGEST_WINDOW entries in a ring; a 76-skipped entry is unknown.
            final long applied = feed.appliedDigest(s);
            if (applied != 0 && applied != digest) {
                if (countDiffering(templateId, s, tradeId, marketId)) {
                    return V_REFUSED; // the lane was blocked already: its entries no longer move the latch
                }
                if (s == 1 && freshRecord) {
                    // another FRESH under the bound epoch: the ME was re-genesised (or restored) reusing the epoch, genesis only
                    // (belt: only a 68 FRESH; any other template labelled seq 1 is the SOURCE_SCHEMA row below)
                    latch(FeedHaltReason.EPOCH_MISMATCH, Math.max(1L, c + 1), s, 0L, 0L, m, 0L, tradeId);
                } else {
                    // the source served other content at an applied seq (an in-epoch ME rewind, or a corrupt copy): loud,
                    // skip 0 (nothing to skip: the cursor is past it), reach-cleared by the next exactly-next entry
                    latch(FeedHaltReason.SOURCE_SCHEMA, c + 1, s, 0L, 0L, 0L, 0L, tradeId);
                }
                return V_REFUSED;
            }
            if (s != 1 && !feed.digestHeld(s)) {
                feed.countDuplicateUnverified(); // older than the window: cannot be compared (counted, contract 3.8)
            }
            feed.countDuplicate(templateId);
            if (s == feed.lastSkippedJournalSeq()) {
                feed.countSkippedEntryRedelivered(); // FIX-G: a valid copy of an entry a 76 skipped
            }
            return V_DUPLICATE;
        }
        if (s > c + 1) {
            feed.countGap();
            refuseFeed(tradeId, marketId, s, SettleRejectReason.FEED_GAP, c + 1);
            latch(FeedHaltReason.GAP, c + 1, s, 0L, 0L, 0L, 0L, tradeId);
            return V_REFUSED;
        }
        if (g < consumePosition) {
            feed.countEgressRegression(); // D1 row 6: the ME rewound inside its epoch (4.4); skip 0, never consumable
            latch(FeedHaltReason.SOURCE_SCHEMA, c + 1, s, 0L, 0L, 0L, 0L, tradeId);
            return V_REFUSED;
        }
        return V_APPLY;
    }

    /**
     * An entry of the bound epoch at an applied journalSeq that is not the entry applied there. One line per second of log
     * time at most: a lane that offers its whole journal again differs in every entry. The session is told and blocked;
     * returns whether it was blocked before.
     */
    private boolean countDiffering(final int templateId, final long s, final long tradeId, final int marketId) {
        final boolean before = sender.differs();
        feed.countDuplicateMismatch(s, senderIdentity());
        if (!sender.isTrusted()) {
            sender.differs(true);
            refuseFeed(tradeId, marketId, s, SettleRejectReason.LANE_DIFFERS, feed.duplicateMismatchCount());
        }
        logDiffering(templateId, s);
        return before;
    }

    private void logDiffering(final int templateId, final long s) {
        final long now = lastLogTime;
        if (differingLoggedAt != 0 && now - differingLoggedAt < clusterTime.millis(1_000L)) {
            return; // its count and journalSeq stand in the next line, the feed report and the metrics
        }
        differingLoggedAt = now;
        LOG.warn("FEED DUPLICATE DIFFERS: template %d at journalSeq %d from identity %d is not the entry applied there"
                + " (cursor %d): two copies of the match journal differ, and this does not say which one is right; nothing"
                + " more is booked from that session until it has compared again; %d in all, at logPosition=%d", templateId,
                s, senderIdentity(), feed.lastAppliedJournalSeq(), feed.duplicateMismatchCount(), logPosition);
    }

    /** ORIGIN SettleRejected for a v3 feed refusal: journalPosition = journalSeq. */
    private void refuseFeed(final long tradeId, final int marketId, final long s, final SettleRejectReason reason, final long detail) {
        settleRejectCount++;
        sink.onSettleRejected(tradeId, marketId, s, reason, detail);
    }

    /** 3.3: {@code c := s}, {@code P := max(P, g)}, the entry's digest (3.8), then the reach-clear. */
    private void commit(final long s, final long g, final long digest) {
        feed.advanceCursorTo(s);
        feed.recordDigest(s, digest);
        if (g > consumePosition) {
            consumePosition = g;
        }
        reachClear();
        startCheckCursor(s);
    }

    /** The feed cursor moved to {@code s}, by an applied entry or by a skip: it may have reached the match engine's head. */
    private void startCheckCursor(final long s) {
        if (startCheck.openChecks() != 0 || startCheck.unreadHead() != 0) {
            final int before = startCheck.visible();
            startCheck.cursorAt(s);
            startCheckChanged(startCheck.visible() != before);
        }
    }

    /** The entry whose turn it is: the bound epoch, exactly the next sequence, no egress below the one consumed. */
    private boolean isNext(final long s, final long m, final long g) {
        return m == feed.boundMeEpoch() && s == feed.lastAppliedJournalSeq() + 1 && g >= consumePosition && !startCheck.behind();
    }

    /**
     * 3.3 reach-clear, the only automatic exit; it never moves the cursor. With the lane-halt table, the slot (SOURCE_SCHEMA,
     * SETTLE_REFUSED) clears and KEEPS its NONGAP_AWAITING_OPEN holder; every lane-halt record whose {@code c >= seen - 1}
     * goes; when that empties the table and the holder set is empty, the BRIDGE_HALT bit (only it) is cleared (4R.1 rule 1).
     */
    private void reachClear() {
        if (!feed.latched()) {
            return;
        }
        final long c = feed.lastAppliedJournalSeq();
        final FeedHaltReason reason = feed.latchReason();
        final boolean reached;
        switch (reason) {
            case SOURCE_SCHEMA:
            case SETTLE_REFUSED: reached = feed.latchSkipSeq() != 0 ? c >= feed.latchSkipSeq() : c >= feed.latchExpectedSeq(); break;
            default: reached = false; break; // NONE, and the genesis-only EPOCH_MISMATCH / SOURCE_UNBOUND
        }
        if (reached) {
            feed.zeroLatch();
            feed.countLatchAutoClear();
            sink.onOrderFault(OrderFaultKind.FEED_HALT, 0L, 0L, 0, c, 0L, logPosition);
            sink.onFeedLatchCleared(reason, 0L, true);
            feed.releaseNonGapOnReach(); // keeps the holder (the operator's OPEN); only the ANY_REASON seam drops it
        }
        reopen(feed.reopenAction(clearReachedRecords(c)), c);
    }

    /** 4R.1 rule 2: remove the lane-halt records reached at {@code c}; true when that removed the GAP holder. */
    private boolean clearReachedRecords(final long c) {
        final boolean held = feed.holds(FeedState.HOLDER_GAP);
        final int n = feed.reachClearRecords(c);
        for (int i = 0; i < n; i++) {
            feed.countLatchAutoClear();
            sink.onOrderFault(OrderFaultKind.FEED_HALT, 0L, 0L, 0, c, 0L, logPosition);
            sink.onFeedLatchCleared(FeedHaltReason.GAP, 0L, true);
        }
        return n > 0 && held && !feed.holds(FeedState.HOLDER_GAP);
    }

    /**
     * 4R.1 rules 1 and 5: clear the GLOBAL BRIDGE_HALT bit (never {@code clearAll}: ADMIN, GENESIS, ME_CAPACITY, ... stay).
     * Idempotent: {@code clearReason} is false when the bit is not set, and then nothing is broadcast or counted.
     * {@code core_gate_auto_reopen_total} counts opens, not bit clears.
     */
    private void reopen(final int action, final long c) {
        if (action == FeedState.REOPEN_NONE) {
            return;
        }
        final boolean cleared = action == FeedState.REOPEN_ALL ? gate.clearAll(OrderEntryGate.GLOBAL)
                : gate.clearReason(OrderEntryGate.GLOBAL, GateReason.BRIDGE_HALT);
        if (!cleared) {
            return;
        }
        final int left = gate.reasons(OrderEntryGate.GLOBAL); // read first: the refills of a reopening may close the gate again
        final boolean opened = left == 0;
        admissionChanged(OrderEntryGate.GLOBAL);
        if (opened) {
            feed.countGateAutoReopen();
        }
        sink.onGateAutoReopen(c, opened, left, feed.laneHaltCount());
    }

    /** Exit class of a latch reason (5.1): 1 auto, 2 admin, 3 genesis, 4 none. */
    private static int exitClass(final FeedHaltReason r) {
        switch (r) {
            case GAP: return 1;
            case SOURCE_SCHEMA:
            case SETTLE_REFUSED: return 2;
            case EPOCH_MISMATCH:
            case SOURCE_UNBOUND: return 3;
            case CORE_BEHIND: return 4; // nothing replaces it
            default: return 0;
        }
    }

    /** 5.1 precedence of a new (non-GAP) latch against the one slot. */
    private int latchDecision(final FeedHaltReason reason, final long skip) {
        if (!feed.slotLatched()) {
            return L_WRITE;
        }
        final int next = exitClass(reason);
        final int current = exitClass(feed.latchReason());
        if (next > current) {
            return L_WRITE;
        }
        if (next == current && skip != 0 && feed.latchSkipSeq() == 0) {
            return L_WRITE; // A skippable latch replaces a skip-0 one of its class
        }
        if (skip != 0 && feed.latchSkipSeq() == skip) {
            return L_MERGE; // latchTradeId is L + 1 on both sides by construction: nothing changes
        }
        return L_SUPPRESS;
    }

    /**
     * 5.1 / 5.2: raise, replace, merge or suppress a latch. With the lane-halt table, a GAP the core detected itself goes to the lane-halt
     * table as the record of {@link FeedState#CORE_DETECTED_IDENTITY}; a later one merges into it ({@code seen = max}); an
     * unchanged merge counts as suppressed.
     */
    private void latch(final FeedHaltReason reason, final long expected, final long seen, final long skip, final long tradeId,
                       final long meEpochSeen, final long bridgeIdentity, final long rawTradeId) {
        if (reason == FeedHaltReason.GAP) {
            final int at = feed.recordCoreGap(expected, seen, logPosition);
            if (at == FeedState.HALT_DUPLICATE) {
                feed.countLatchSuppressed();
            } else {
                gapEffects(at, rawTradeId);
            }
            return;
        }
        switch (latchDecision(reason, skip)) {
            case L_WRITE:
                writeLatch(reason, expected, seen, skip, tradeId, meEpochSeen, bridgeIdentity, rawTradeId);
                break;
            case L_MERGE:
                break;
            default:
                feed.countLatchSuppressed();
                break;
        }
    }

    /**
     * 5.2 latching effects of a slot (non-GAP) latch: the fields, the NONGAP_AWAITING_OPEN holder, the
     * BRIDGE_HALT bit, the FeedHaltApplied OrderFault, the node-local sink call.
     */
    private void writeLatch(final FeedHaltReason reason, final long expected, final long seen, final long skip, final long tradeId,
                            final long meEpochSeen, final long bridgeIdentity, final long rawTradeId) {
        feed.writeLatch(reason, expected, seen, skip, tradeId, meEpochSeen, bridgeIdentity, logPosition);
        feed.holdAwaitingOpen();
        suspendGateInternally(OrderEntryGate.GLOBAL, GateReason.BRIDGE_HALT);
        sink.onOrderFault(OrderFaultKind.FEED_HALT, 0L, 0L, 0, seen, expected, logPosition);
        sink.onFeedLatch(reason, expected, seen, skip, rawTradeId);
    }

    /**
     * 5.2 latching effects of a lane-halt record (index {@code at}) or the overflow record ({@link FeedState#HALT_OVERFLOW}):
     * the BRIDGE_HALT bit (the holder was added by the table), the FeedHaltApplied OrderFault with the record's values, the
     * node-local sink call.
     */
    private void gapEffects(final int at, final long rawTradeId) {
        final boolean overflow = at == FeedState.HALT_OVERFLOW;
        final long expected = overflow ? feed.overflowExpected() : feed.laneHaltExpected(at);
        final long seen = overflow ? feed.overflowSeen() : feed.laneHaltSeen(at);
        suspendGateInternally(OrderEntryGate.GLOBAL, GateReason.BRIDGE_HALT);
        sink.onOrderFault(OrderFaultKind.FEED_HALT, 0L, 0L, 0, seen, expected, logPosition);
        sink.onFeedLatch(FeedHaltReason.GAP, expected, seen, 0L, rawTradeId);
    }

    /**
     * The one place a gate or a circuit breaker change goes through once it is applied: announce it, then let the order
     * engine halt or reopen the markets it moved. GLOBAL moves every market.
     */
    public void admissionChanged(final int marketId) {
        emitAdmission(marketId, false);
        orders.workingChanged(marketId);
    }

    /** The AdmissionState of one gate with its reason set and the market's breaker (GLOBAL has none). */
    private void emitAdmission(final int marketId, final boolean toOrigin) {
        final com.openexchange.core.domain.HaltedBy haltedBy = marketId == OrderEntryGate.GLOBAL
                ? com.openexchange.core.domain.HaltedBy.NONE : orders.market(marketId).haltedBy;
        sink.onAdmissionState(marketId, gate.state(marketId), gate.reason(marketId), haltedBy, lastLogTime, logPosition, toOrigin,
                gate.reasons(marketId));
    }

    // 3.8: the entry digest, over the decoded fields the core applies (a 62 entry and the same 61 digest alike)
    private static final long K_TRADE = 0x61L;
    private static final long K_TERMINAL = 0x63L;
    private static final long K_OUTCOME = 0x64L;
    private static final long K_RELEASE = 0x67L;
    private static final long K_CONFIG = 0x68L;
    private static final long K_MARKET = 0x69L;

    // The digest definition is part of behaviour 3 (contract 3.8): pinned by DigestVectorTest. Behaviour 3 is in the
    // production; the digest and every v3 rule freeze at the first v3 log outside a test rig
    // 3.10 item 5) and may change only under a new behaviour version from then on.

    /** 3.8 digest of a 61 or of one 62 entry. */
    public static long tradeDigest(EntryDigest d, long egressSeq, long journalSeq, long tradeId, int marketId, long takerLegId,
                                   long takerUserId, long makerLegId, long makerUserId, long price, long quantity,
                                   boolean takerIsBuy, long meTimestamp, long takerOmsOrderId, long makerOmsOrderId, long meEpoch) {
        return d.begin().add(egressSeq).add(journalSeq).add(tradeId).add(marketId).add(takerLegId).add(takerUserId)
                .add(makerLegId).add(makerUserId).add(price).add(quantity).add(takerIsBuy ? 1 : 0).add(meTimestamp)
                .add(takerOmsOrderId).add(makerOmsOrderId).add(meEpoch).over(K_TRADE);
    }

    /** 3.8 digest of a 63. */
    public static long terminalDigest(EntryDigest d, long egressSeq, long journalSeq, long legId, long userId, int marketId,
                                      int statusCode, int meRejectReason, long meTimestamp, long omsOrderId, long meEpoch) {
        return d.begin().add(egressSeq).add(journalSeq).add(legId).add(userId).add(marketId).add(statusCode)
                .add(meRejectReason).add(meTimestamp).add(omsOrderId).add(meEpoch).add(0).over(K_TERMINAL);
    }

    /**
     * 3.8 digest of a 64, widened: the fields, then orderType, orderSide, appliedPosition, status,
     * timeInForce, expectedOldRemaining, ledgerSize, ledgerCapacity, behaviorVersion.
     */
    public static long outcomeDigest(final EntryDigest d, final MeOutcomeView v) {
        return d.begin().add(v.egressSeq).add(v.journalSeq).add(v.commandIdHigh).add(v.commandIdLow).add(v.userId)
                .add(v.omsOrderId).add(v.oldOrderId).add(v.price).add(v.quantity).add(v.budget)
                .add(v.marketId).add(v.commandKind).add(v.result).add(v.orderId).add(v.reason)
                .add(v.oldCancelled ? 1 : 0).add(v.meTimestamp).add(v.meEpoch).add(v.orderType).add(v.orderSide)
                .add(v.appliedPosition).add(v.status).add(v.timeInForce).add(v.expectedOldRemaining).add(v.ledgerSize)
                .add(v.ledgerCapacity).add(v.behaviorVersion).over(K_OUTCOME);
    }

    /**
     * 3.8 digest of a 67, widened: egressSeq, journalSeq, meEpoch, releaseSeq, ledgerSize,
     * ledgerCapacity, tombstoneRanges, the entry count, then every entry (commandIdHigh, idLowFloor, scope, result, removed)
     * in group order.
     */
    public static long releaseDigest(final MeReleaseView v) {
        long h = digest(K_RELEASE, v.egressSeq);
        h = digest(h, v.journalSeq);
        h = digest(h, v.meEpoch);
        h = digest(h, v.releaseSeq);
        h = digest(h, v.ledgerSize);
        h = digest(h, v.ledgerCapacity);
        h = digest(h, v.tombstoneRanges);
        h = digest(h, v.count);
        for (int i = 0; i < v.count; i++) {
            h = digest(h, v.commandIdHigh[i]);
            h = digest(h, v.idLowFloor[i]);
            h = digest(h, v.scope[i]);
            h = digest(h, v.result[i]);
            h = digest(h, v.removed[i]);
        }
        return h;
    }

    /** 3.8 digest of a 68. */
    public static long configDigest(long egressSeq, long journalSeq, long meEpoch, long configVersion, long behaviorVersion,
                                    long ledgerCapacity, int maxWireVersion, ConfigDecision decision) {
        return digest(digest(digest(digest(digest(digest(digest(digest(digest(K_CONFIG, egressSeq), journalSeq),
                meEpoch), configVersion), behaviorVersion), ledgerCapacity), maxWireVersion), decision.code()), 0);
    }

    /** Digest of a 69; the symbol goes in as its length and its characters. */
    public static long marketDigest(final long egressSeq, final long journalSeq, final long meEpoch, final long configVersion,
                             final int marketId, final String symbol, final long minPrice, final long maxPrice,
                             final long tickSize) {
        long h = digest(digest(digest(digest(digest(K_MARKET, egressSeq), journalSeq), meEpoch), configVersion), marketId);
        h = digest(h, symbol.length());
        for (int i = 0; i < symbol.length(); i++) {
            h = digest(h, symbol.charAt(i));
        }
        return digest(digest(digest(h, minPrice), maxPrice), tickSize);
    }

    /** One step of the deterministic 64-bit entry digest; never 0 (0 means "content unknown"). */
    static long digest(final long h, final long v) {
        long x = (h ^ 0x9E3779B97F4A7C15L) * 0xBF58476D1CE4E5B9L + v;
        x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
        x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
        x ^= x >>> 31;
        return x == 0 ? 1 : x;
    }

    /**
     * Pin each initial risk and limits row until the first OPEN is applied to the replicated log.
     * A later ADMIN write cannot replace a checked row between verification and that OPEN. The one exception: the three bounds
     * of the limits record may be raised, so that opening balances of more users than planned can still be booked.
     * A subsequent operational suspension does not set GENESIS again.
     */
    public boolean catalogGenesisHeld() {
        return coreConfig.configured() && (gate.reasons(OrderEntryGate.GLOBAL) & (1 << GateReason.GENESIS.code())) != 0;
    }

    /** OrderEntryGate (ADMIN, replicated): set one gate; DUPLICATE when unchanged; broadcast the new state. */
    public void applyOrderEntryGate(long correlationId, int marketId, GateState state, GateReason reason, long timestamp) {
        observeLogTime(timestamp);
        if (refusedByHold(73, correlationId, timestamp)) {
            return;
        }
        if (!gate.validMarket(marketId) || state == null || reason == null) {
            sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.UNKNOWN_MARKET.code(), 0L);
            return;
        }
        if (refuseUnconfigured()) {
            return;
        }
        // D4: ADMIN sets only ADMIN-owned bits; OPEN clears every bit once the two refusals pass
        final boolean changed;
        if (state == GateState.SUSPENDED) {
            final boolean cancelsOnly = reason == GateReason.CANCELS_ONLY && marketId == OrderEntryGate.GLOBAL
                    && (gate.has(marketId, reason) || startCheck.matchUnanswered());
            if (!cancelsOnly && !OrderEntryGate.adminOwned(reason)) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 0L);
                return;
            }
            changed = gate.addReason(marketId, reason);
            if (changed && cancelsOnly) {
                orders.forgetCancelledCommands();
            }
        } else {
            if (!hold.open()) {
                hold.countRefused(); // clearAll below would take the bit of the hold too; only its lift does
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, heldReason().code(), 0L);
                return;
            }
            // CORE_BEHIND opens nothing at all; a start check ends by its parts, so only the global gate waits for it
            final CoreRejectReason held = startCheck.behind() ? CoreRejectReason.CORE_BEHIND
                    : marketId != OrderEntryGate.GLOBAL || startCheck.openChecks() == 0 ? null
                    : startCheck.matchOlder() ? CoreRejectReason.MATCH_BEHIND : CoreRejectReason.START_CHECK;
            if (held != null) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, held.code(), 0L);
                return;
            }
            if (gate.has(marketId, GateReason.BOOK_PENDING)) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.BOOK_NOT_READY.code(), 0L);
                return; // clearAll below would take the bit too, and orders would reach a match engine without the book
            }
            final int bits = gate.reasons(marketId);
            if ((bits & (1 << GateReason.BRIDGE_HALT.code())) != 0 && feed.latched()) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.FEED_HALTED.code(), 0L);
                return;
            }
            if (marketId == OrderEntryGate.GLOBAL && limits.maxRememberedRequests() == 0) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.LIMITS_MISSING.code(), 0L);
                return; // no CoreLimitsSet has named the bounds on remembered requests, users and open orders: no default
            }
            if (marketId == OrderEntryGate.GLOBAL && (feed.boundMeEpoch() == 0 || feed.meBehaviorVersion() < 2)) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.ME_LANE_INACTIVE.code(), 0L);
                return; // X13: GLOBAL stays closed until the ME epoch is bound
            }
            if (marketId == OrderEntryGate.GLOBAL && limitAboveMatch(limits.maxOpenOrders())) {
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.LIMIT_ABOVE_MATCH.code(), 0L);
                return; // the limits were recorded before the matching engine was bound
            }
            if (marketId == OrderEntryGate.GLOBAL && reason != GateReason.BRIDGE_HALT
                    && (feed.holders() & FeedState.HOLDER_NONGAP_AWAITING_OPEN) != 0) {
                // A halt holder (a non-GAP reach-clear, 76 {GAP, 0}, 76 {SOURCE_SCHEMA|SETTLE_REFUSED})
                // is released only by an OPEN that names what it clears. Holder bits ride the snapshot and the OPEN's
                // reason is a log entry, so the outcome is replicated and replay-safe.
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.HALT_HOLDER_PENDING.code(), 0L);
                return;
            }
            if (marketId == OrderEntryGate.GLOBAL && gate.has(marketId, GateReason.CANCELS_ONLY)) {
                endAllDue(); // what is over by now is forgotten, not given by the opening
                // and before the check below: this can be what closes the gate because nothing matches
            }
            if (marketId == OrderEntryGate.GLOBAL && gate.has(marketId, GateReason.NO_MATCHING)) {
                // last: what an operator has to do first is answered first; this one ends by itself
                sink.onAdminAck(correlationId, 73, AdminResult.REJECTED, CoreRejectReason.NO_MATCHING.code(), 0L);
                return;
            }
            changed = gate.clearAll(marketId);
            if (marketId == OrderEntryGate.GLOBAL) {
                feed.clearHolders(); // ADMIN OPEN empties the holder set
            }
        }
        sink.onAdminAck(correlationId, 73, changed ? AdminResult.ACCEPTED : AdminResult.DUPLICATE, 0, 0L);
        if (changed) {
            admissionChanged(marketId);
        }
    }
}
