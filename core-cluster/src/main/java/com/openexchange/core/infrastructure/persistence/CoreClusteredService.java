// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.LongWork;
import com.openexchange.cluster.member.SnapshotMode;
import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import com.openexchange.cluster.member.MemberShadowProducer;
import com.openexchange.cluster.member.StateCheck;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder;
import com.openexchange.core.infrastructure.publisher.SessionEgressQueue;
import io.aeron.Aeron;
import io.aeron.Counter;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.collections.Long2ObjectHashMap;
import org.agrona.collections.MutableInteger;
import org.agrona.concurrent.IdleStrategy;

import java.util.Collection;
import java.util.Iterator;
import java.util.concurrent.TimeUnit;

/**
 * Aeron {@link ClusteredService} for the core: the boundary that turns the deterministic
 * {@link CoreEngine} into a replicated cluster service. Thin: ingress is decoded by
 * {@link CoreSbeDemuxer} and applied to the engine (on every replica, deterministically); egress is
 * emitted by {@link CoreEventPublisher} to client sessions (leader only); snapshots go through the
 * unit-tested {@link BalanceSnapshotCodec}.
 *
 * <p><b>Phase 0 status:</b> the ingress path and the snapshot byte format are exercised by the
 * determinism + codec test suites. The Aeron snapshot <em>transport</em> (offer/poll/reassemble) and
 * live leader egress are exercised when the node is first booted (Phase 2 shadow mode) — that is where
 * the two-cluster-on-one-box capacity is validated on appropriate hardware. Money egress is reliable
 * (never shed): {@link #enqueueEgress} queues rather than drops.</p>
 *
 * <p><b>Egress shape.</b> Apply writes encoded frames into a per-session {@link SessionEgressQueue} —
 * request-scoped frames (acks, rejects, query replies) into the ORIGIN session's queue only, shared
 * streams into every subscriber's (see {@link #enqueueEgress} for the routing and its delivery
 * contract); {@link #drainEgress()} offers them in bulk at the end of every {@code onSessionMessage}.
 * Under load
 * that is opportunistic batching (each drain sends whatever accumulated, so batches form by
 * themselves) — and since schema v5 the drain also COALESCES consecutive same-type high-rate events
 * into one batch frame (see {@link SessionEgressQueue}), so a MeJournalTradeBatch worth of ingress leaves as a
 * handful of offers instead of hundreds; at low rate the queue holds one command's events and latency
 * is unchanged. A per-term
 * cluster timer, the egress drain backstop, drains as well, for "a consumer unblocked but no further ingress
 * arrived": it is armed only while some queue still holds frames after a drain, never on an idle leader, and it is
 * never the normal path, which is what keeps this from repeating the matching engine's 20 ms flush-timer latency
 * mistake. A second leader timer, the liveness tick, appends one TimerEvent every {@code LIVENESS_TICK_MS} so the
 * log and its cluster time keep moving while there is a leader (the replica's time-lag readiness reads that).
 * Offers cannot be moved off this thread: Aeron's
 * {@code ClusteredServiceAgent.offer} rejects calls made from {@code doBackgroundWork},
 * {@code onStart}, {@code onRoleChange} and {@code onTerminate}.</p>
 */
public final class CoreClusteredService implements ClusteredService {

    // Every replicated-state mutation goes through the applier (engine, demuxer, envelope).:
    // a CoreConfig cross-check failure stops this node, through the same seam as the apply fence; failFast
    // is read lazily, so a test's recorder swapped in later is the one that runs.
    private final CoreLogApplier applier = new CoreLogApplier(() -> this.failFastIncompatible.run());
    // Read-only aliases of the applier's instances (declared after it: field order matters).
    private final CoreEngine engine = applier.engine();
    private final CoreSbeDemuxer demuxer = applier.demuxer();
    private final com.openexchange.core.infrastructure.metrics.CapacityMetrics capacityMetrics =
            new com.openexchange.core.infrastructure.metrics.CapacityMetrics(engine);

    {
        // The replicated registration decides; these are its leader-local transport effects.
        applier.setConfigAppliedListener(this::onConfigApplied);
        applier.setLiveLog(this::liveLog);
        applier.setTransportHooks(new CoreSbeDemuxer.TransportHooks() {
            public void onSessionRegistered(final long sessionId, final int channelMask, final boolean resumable) {
                if (!isLeader || cluster == null) {
                    return;
                }
                refreshSessionsIfNeeded();
                final SessionEgressQueue queue = egressBySessionId.get(sessionId);
                if (queue != null) {
                    bindScope(queue); // the user scope and the class's channels, then the registered mask within them
                    queue.subscribe(channelMask);
                    if (resumable) {
                        queue.markResumable();
                    }
                }
            }

            public void onSessionRejected(final long sessionId) {
                if (!isLeader || cluster == null) {
                    return;
                }
                refusedSessions.addLong(sessionId); // closed after this apply's drain: closeRefusedSessions
            }
        });
    }

    /**
     * The sessions the frame being applied refused (service thread, leader only). Filled and emptied inside one
     * {@code onSessionMessage}, so no other callback and no snapshot ever sees an entry.
     */
    private final org.agrona.collections.LongArrayList refusedSessions = new org.agrona.collections.LongArrayList();

    private Cluster cluster;
    private IdleStrategy idleStrategy;
    /**
     * The service's role, written on the service thread only ({@code onStart}, {@code onRoleChange}); volatile because
     * the shadow puller's leader gate reads it from its own thread ({@link #leaderNow}).
     */
    private volatile boolean isLeader;
    /** The consensus module context ClusterConfig wired (the members table names this node's archive endpoint). */
    private volatile io.aeron.cluster.ConsensusModule.Context consensusContext;
    /** The startup pull's puller (3b) while and after it ran, for the metrics; null when none ran. */
    private volatile com.openexchange.cluster.shadow.ShadowPuller startupPuller;

    // ---------------------------------------------------------------- (stub mode, restore paths, floor)
    /** The 3.5 settings, parsed once at construction (the boot guard parsed and refused the same table earlier). */
    private final SnapshotModeSettings snapshotModeSettings;
    /** Node-local (3.1): decides what THIS node's onTakeSnapshot writes; never reaches the applier (rule 12.1). */
    private final SnapshotMode snapshotMode;
    private final SnapshotModeCounters snapshotModeCounters = new SnapshotModeCounters();
    private final com.openexchange.cluster.shadow.ShadowCounters shadowCounters =
            new com.openexchange.cluster.shadow.ShadowCounters();
    /** Deep verdicts for the life of this process, shared by the restore and the housekeeping. */
    private final com.openexchange.cluster.shadow.ShadowVerdicts shadowVerdicts =
            new com.openexchange.cluster.shadow.ShadowVerdicts();
    /** Set by a SKIP restore; cleared by the first callback whose frame end is past P_s. */
    private com.openexchange.cluster.log.SkipWindow skipWindow;
    /** The image above the snapshot this member started from; null: it started from the snapshot's position. */
    private com.openexchange.cluster.shadow.ShadowHeader restoredAhead;
    /** The event sink the service runs with (the tail swaps a counting sink in and back, review F3). */
    private java.util.function.IntFunction<com.openexchange.core.domain.CoreEventSink> livePublisher;
    /** Test seam: the writer version a stand-in later build has for a version this build has no codec of. */
    private java.util.function.IntUnaryOperator egressVersions = version -> version;

    void useEgressVersions(final java.util.function.IntUnaryOperator other) {
        this.egressVersions = other;
    }
    /** Test seam: a leader that is killed after its term began and before its own entry is in the log says nothing. */
    static java.util.function.BooleanSupplier diesBeforeOwnPass = () -> false;
    /** Test seams (review F8); production: none. */
    ShadowFaults shadowFaults = ShadowFaults.NONE;
    /** Runtime-net control only: a watermark other than the floor (must trip watermarkIs). */
    java.util.function.LongSupplier prunerWatermarkOverride;
    /**
     * Test seam: the off-box retention settings of this member instead of the process settings (one JVM, three
     * members).
     */
    OffBoxOverride offBoxOverride;

    /** The off-box retention settings a test gives one member: the mode, both alarm bounds and the limit of the hold. */
    record OffBoxOverride(com.openexchange.cluster.OffBoxWatermark.Mode mode, long alarmBytes, long staleMs,
                          long maxHoldBytes) {
    }
    /**
     * Test seam: sees every frame the publisher emits on THIS member, before the leader
     * gate of {@link #enqueueEgress}, so a test can compare a restarted follower's event stream with the leader's for
     * the same frames. Null in production (one volatile read per emitted frame, no allocation).
     */
    volatile CoreEventPublisher.Egress egressTap;
    private volatile MemberShadowHousekeeping shadowHousekeeping;
    /** The engine's recorded genesis nonce as this thread last saw it, for the housekeeping thread (0 before ADOPT). */
    private volatile long publishedGenesisId;

    /** Production: the settings come from this process's environment ({@code SNAPSHOT_MODE} and the 3.5 table). */
    public CoreClusteredService() {
        this(SnapshotModeSettings.fromEnv());
    }

    public CoreClusteredService(final SnapshotModeSettings settings) {
        this.snapshotModeSettings = java.util.Objects.requireNonNull(settings, "settings");
        this.tailReadBudget = settings.newTailReadBudget();
        this.snapshotMode = settings.mode();
        this.shadowProducer = new MemberShadowProducer(new MemberShadowProducer.Host(snapshotMode,
                settings.producerSettings(), readiness, () -> readyOutsideSnapshot, () -> consensusReadiness,
                () -> leaderOutsideSnapshot, () -> isLeader,
                () -> leadershipTermId, () -> termBaseLogPosition, this::skipWindowActive, () -> shadowHousekeeping,
                () -> shadowFaults, settings.witnessAlarmMs()));
    }

    /**
     * The one replay budget of this member's journal tail readers (the restore's money and order journal reads, the
     * housekeeping's periodic read): {@code JOURNAL_TAIL_READ_BUDGET_BYTES} per {@code JOURNAL_TAIL_READ_WINDOW_MS}.
     */
    private final com.openexchange.cluster.journal.TailReadBudget tailReadBudget;

    /** The follower producer (node-local: decides only whether THIS node writes a copy of its own image). */
    private final MemberShadowProducer shadowProducer;
    /** The digest of this member's state at its next snapshot, on request; null: no probe endpoint. */
    private StateCheck stateCheck;
    /**
     * The readiness verdict of the last background poll while the consensus module was not in its SNAPSHOT state (the
     * producer's readiness leg): during a ClusterAction the module is in SNAPSHOT and readiness is withdrawn on every
     * node by construction, so the leg reads the verdict from just before the action.
     */
    private volatile boolean readyOutsideSnapshot;
    /**
     * The leader the wire named in the same poll as {@link #readyOutsideSnapshot} (service thread). A poll that runs
     * once the module is in SNAPSHOT can find the consensus counters changing and names no leader for that moment.
     */
    private com.openexchange.cluster.ConsensusReadiness.LeaderCheckpoint leaderOutsideSnapshot;
    /** The current term's base log position (term event, or the RecordingLog after a shadow restore); -1 unknown. */
    private long termBaseLogPosition = -1L;
    /** Negative-control state only: an action whose serialize the {@code produceOutsideCallback} seam moved. */
    private long pendingOutsideCallbackPosition = -1L;

    /**
     * The three leader timers: the egress drain backstop, the liveness tick and the deadline sweep. Each id is
     * recognised by its band in {@link #onTimerEvent} ({@link CoreLogApplier#timerKind}), so every node identifies it
     * deterministically after any recover/replay; this is the match#25/#26 lesson (a counter-allocated id desynced
     * across switchovers and silently killed the flush chain). Rescheduling the same id is idempotent, so at most one
     * timer of each kind exists cluster-wide.
     *
     * <p>Timer ids are per LEADERSHIP TERM: {@code BASE + leadershipTermId * TIMER_ID_TERM_STRIDE}. Aeron 1.53's
     * consensus module counts,
     * per correlationId, every TimerEvent a node consumes from the log while no timer with that id is pending
     * ({@code onReplayTimerEvent}: followers do this for every expiry, the leader only during replay/catch-up) and
     * silently swallows that many later {@code scheduleTimer} calls for the id ({@code onScheduleTimer}); the map is
     * never pruned. A fixed id is therefore poisoned on a node that was a follower for a while: after it becomes
     * leader its first re-arm is swallowed, {@code *Armed} stays true and the periodic timer is dead. A fresh id per
     * term starts at count 0 on the new leader, the same id is safe within the term (the live leader never feeds the
     * counter), and the map grows by one key per term, not per tick. The rule binds all three kinds alike: each is
     * armed only on the leader, only under the current term's id, only from a callback where scheduling is legal, and
     * a flag cleared in onRoleChange means the next legal callback arms a fresh one. A kind that is armed only some
     * of the time (the drain, the sweep) is still safe: whether it fires zero or many times in a term, only its own
     * term's leader ever schedules that id, and that leader never replays its own term's events.</p>
     */
    private static final long EGRESS_DRAIN_TIMER_BASE = CoreLogApplier.EGRESS_DRAIN_TIMER_BASE;
    private static final long LIVENESS_TIMER_BASE = CoreLogApplier.LIVENESS_TIMER_BASE;
    static final long SWEEP_TIMER_BASE = CoreLogApplier.SWEEP_TIMER_BASE;
    /** The ids term 0 would use; kept for the in-process service test. */
    static final long EGRESS_DRAIN_TIMER_ID = EGRESS_DRAIN_TIMER_BASE;
    static final long LIVENESS_TIMER_ID = LIVENESS_TIMER_BASE;
    static final long SWEEP_TIMER_ID = SWEEP_TIMER_BASE;
    /** Current leadership term (from onNewLeadershipTermEvent, also seen during replay); -1 until known. */
    private long leadershipTermId = -1L;

    static boolean isSweepTimerId(final long correlationId) {
        return CoreLogApplier.isSweepTimerId(correlationId);
    }

    static boolean isDrainTimerId(final long correlationId) {
        return CoreLogApplier.isDrainTimerId(correlationId);
    }

    /** Terms are spaced by {@link #TIMER_ID_TERM_STRIDE} so consecutive terms never use adjacent ids (control runs). */
    static final long TIMER_ID_TERM_STRIDE = CoreLogApplier.TIMER_ID_TERM_STRIDE;

    private long termTimerId(final long base) {
        if (shadowFaults.timerIdsFromTermZero) {
            return base; // Negative control only (the K3 shape): the term-0 id whatever the term
        }
        return CoreLogApplier.timerId(base, Math.max(0L, leadershipTermId)); // fails closed past the band
    }
    /** The drain backstop: armed only while some egress queue still holds frames after a drain. */
    static final long EGRESS_DRAIN_BACKSTOP_MS = 10;
    /**
     * The liveness tick: one 64-byte TimerEvent per period on the leader, so a quiet log still advances. Bounded by
     * the 1 s liveness contract the replica's time-lag readiness relies on (cluster-kit ReplicaReadiness, default
     * REPLICA_READY_TIME_LAG_MS 3 s); about 128 B/s, 11 MB a day.
     */
    static final long LIVENESS_TICK_MS = 500;
    /**
     * The ONE deadline sweep timer; constant id, re-armed at the latest after SWEEP_PERIOD_MS while the index is
     * non-empty, and at once while due entries are left behind. An order that arrives during a sweep waits for it, so
     * under load the sweeps come more often and each one stays near {@link #SWEEP_AIM} entries ({@link #paceSweeps}).
     */
    static final long SWEEP_PERIOD_MS = 100;
    /** The shortest time between two sweeps that leave nothing behind: one tick of the timer wheel. */
    static final long SWEEP_FLOOR_MS = 1;
    /** The entries one sweep should pop: about 10 us of work. */
    static final int SWEEP_AIM = 32;
    private boolean sweepArmed;
    /** The id the last sweep arm passed to {@code scheduleTimer}, or -1 (observability for 11.10, D5). */
    private volatile long lastArmedSweepTimerId = -1;
    private volatile long sweepTimerFires;

    // Per-session egress queues, plus a cached array so the money path iterates without allocating
    // (cluster.clientSessions() returns a JDK unmodifiable wrapper whose iterator() allocates).
    private final Long2ObjectHashMap<SessionEgressQueue> egressBySessionId = new Long2ObjectHashMap<>();
    private SessionEgressQueue[] egressQueues = new SessionEgressQueue[0];
    /** The off-heap memory of all the queues, bounded for one session and for all together. */
    private final com.openexchange.core.infrastructure.publisher.EgressMemory egressMemory =
            com.openexchange.core.infrastructure.publisher.EgressMemory.fromSettings();
    /** {@link #egressMemory}'s held bytes for the metrics thread, written with the other egress counters and at every close. */
    private volatile long egressHeldBytes;
    /** Of {@link #resumableSessionsClosed}, those closed because all queues together had no room. */
    private volatile long closedAtTotalLimit;
    /** Reads the user(s) a broadcast frame is about, for scoped sessions only (see {@link #enqueueEgress}). */
    private final com.openexchange.core.infrastructure.publisher.BroadcastScope broadcastScope =
            new com.openexchange.core.infrastructure.publisher.BroadcastScope();
    /** Peeks ingress frames for the transport-level messages handled or observed at this boundary. */
    private final MessageHeaderDecoder peekHeaderDecoder = new MessageHeaderDecoder();
    /**
     * The session whose command is currently being dispatched — the ORIGIN that request-scoped egress
     * (see {@link CoreEventPublisher.Routing}) is delivered to. Set around {@code demuxer.dispatch}
     * in {@link #onSessionMessage}, null everywhere else: no other entry point (timer, snapshot load)
     * emits request-scoped frames, and {@link #enqueueToOrigin} asserts that. Leader-local transport
     * state like the queues themselves — never replicated, never snapshotted.
     */
    private ClientSession originSession;
    private boolean sessionsDirty = true;
    private boolean drainTimerArmed;
    private volatile long drainTimerFires;
    private boolean livenessTimerArmed;
    private volatile long livenessTimerFires;
    private volatile long resumableSessionsClosed;
    /** Every discard close on this node (written on the service thread only). */
    private volatile long discardClosesTotal;
    /** Refused sessions whose close request the consensus module did not take (written on the service thread only). */
    private volatile long refusedCloseFailuresTotal;

    // Live egress instrumentation, published as Aeron counters so AeronStat (and therefore every bench
    // run) can read them without touching this process. Updated only from the drain and liveness timers, never
    // from the money path. Null when the driver refused them: diagnostics must never stop a node booting.
    private static final int EGRESS_COUNTER_TYPE_ID = 1_000_101;
    private static final long EGRESS_REPORT_INTERVAL_MS = 1_000;
    private boolean countersAttempted;
    private Counter egressPendingBytes;
    private Counter egressBackPressured;
    private Counter egressPeakPendingBytes;
    // The same three values for /metrics, -1 until the first update. The scrape never reads a counter: when Aeron closes
    // the service's client by itself it skips onTerminate, so the endpoint still answers after the client has unmapped
    // the counters file, and reading a counter then crashes the JVM.
    private volatile long egressPendingBytesSeen = -1;
    private volatile long egressBackPressuredSeen = -1;
    private volatile long egressPeakPendingBytesSeen = -1;
    private long lastEgressReport;

    /**
     * Wire this node's money-journal sink onto the engine. Must be called before the container launches
     * so the deterministic service thread can journal from the very first command, replayed or live.
     * Wiring the sink does not arm journaling: that is replicated state, restored from the snapshot or
     * set by a SetMoneyJournal command through the log.
     */
    public void setMoneyJournalSink(com.openexchange.core.domain.MoneyJournalSink journalSink) {
        applier.setMoneyJournalSink(journalSink);
    }

    /** {@link #setMoneyJournalSink} by journal schema version: the recorded behaviour's version picks the writer. */
    public void setMoneyJournal(final com.openexchange.core.infrastructure.journal.MoneyJournal journal) {
        this.moneyJournal = journal;
        journal.genesis(engine::recordedGenesisId);
        applier.setMoneyJournalSinks(journal::writer);
    }

    /** This member's money journal; null in in-process tests that wire a bare sink. */
    private com.openexchange.core.infrastructure.journal.MoneyJournal moneyJournal;

    /** Test seam only (a negative control): a snapshot does not wait for the journals. */
    static volatile boolean ncSnapshotIgnoresJournals;

    /** This member's order journal and its settings; null in in-process tests that never wire one. */
    private com.openexchange.core.infrastructure.journal.OrderJournal orderJournal;
    private com.openexchange.core.infrastructure.journal.OrderJournalSettings orderJournalSettings;

    /**
     * Wire this member's order journal before launch. There is no arming command: the journal is on from genesis on
     * every member (its sequence is the engine's eventSeq), and wiring it decides no replicated state.
     */
    public void setOrderJournal(final com.openexchange.core.infrastructure.journal.OrderJournal journal,
                                final com.openexchange.core.infrastructure.journal.OrderJournalSettings settings) {
        this.orderJournal = journal;
        this.orderJournalSettings = settings;
        applier.setOrderJournalSinks(journal::writer);
    }

    /** The restore-side order-journal rule over this member's archive; holes land in the member's journal. */
    private OrderJournalRestoreRule orderJournalRule() {
        final com.openexchange.core.infrastructure.journal.OrderJournal j = orderJournal;
        if (j == null) {
            return OrderJournalRestoreRule.withoutJournal();
        }
        return new OrderJournalRestoreRule(org.agrona.concurrent.SystemNanoClock.INSTANCE,
                snapshotModeSettings.loadTimeoutMs(), tailReadBudget, new OrderJournalRestoreRule.Holes() {
                    @Override
                    public void declare(final long fromExclusive, final long toInclusive) {
                        j.declareHole(fromExclusive, toInclusive);
                    }

                    @Override
                    public void unreadable(final long restoredSeq) {
                        j.declareUnknown(restoredSeq);
                    }
                });
    }

    private boolean journalsStarted;

    /**
     * The state this member starts from is loaded: the journals' writers may open their recordings, whose names say the
     * number of the first record. Once, before anything is applied on that state.
     */
    private void startJournals() {
        if (journalsStarted) {
            return;
        }
        journalsStarted = true;
        final long genesisId = engine.recordedGenesisId();
        if (moneyJournal != null) {
            moneyJournal.startsAt(engine.getJournalSeq() + 1, genesisId);
        }
        if (orderJournal != null) {
            orderJournal.startsAt(engine.getEventSeq() + 1, genesisId);
        }
    }

    /** True while {@link #awaitJournalsListed} waits. */
    private volatile boolean awaitingJournals;
    /**
     * Both journals' new recordings were listed and the catalog was on the disk in this start. Written once by the
     * service thread, read by the metrics endpoint's; what a writer does later does not change it.
     */
    private volatile boolean journalStartProven;
    /** Brings the archive's catalog to the disk; a test puts another in its place. */
    volatile java.util.concurrent.Callable<Void> catalogForce;

    /**
     * Returns once the archive lists the recording that each journal of this member now writes, and its catalog is on the
     * disk ({@link com.openexchange.core.infrastructure.journal.JournalsListed}).
     *
     * <p>It stands here because of this: while {@code onStart} has not returned, this member's log does not grow, and no
     * image is taken in from elsewhere. The consensus module makes its election only after the service has answered the
     * recovery, and the service answers when {@code onStart} returns; the producer, the housekeeping and the puller begin
     * in {@link #startDurability}, below. The one image a start may fetch comes before, inside the restore. So a member
     * that ends here has the log it had, and the next start finds an image or a snapshot that is above it with
     * {@link JournalBeyondLogRule}, as this one would. Nothing that can move the log's end or bring an image may go in
     * front of this wait.</p>
     */
    private void awaitJournalsListed(final Cluster cluster) {
        final var journals = new com.openexchange.core.infrastructure.journal.JournalsListed(
                org.agrona.concurrent.SystemNanoClock.INSTANCE).journal(moneyJournal).journal(orderJournal);
        if (journals.none()) {
            return;
        }
        final java.io.File archiveDir = new java.io.File(
                cluster.context().clusterDir().getAbsoluteFile().getParentFile(),
                com.openexchange.core.infrastructure.InfrastructureConstants.ARCHIVE_SUB_DIR);
        final java.util.concurrent.Callable<Void> force = catalogForce != null ? catalogForce : () -> {
            com.openexchange.cluster.journal.CatalogOnDisk.force(archiveDir);
            return null;
        };
        awaitingJournals = true;
        final String missing;
        try {
            missing = journals.await(cluster.idleStrategy(), LongWork::serve, force);
        } finally {
            awaitingJournals = false;
        }
        if (missing != null) {
            final String line = "FATAL JOURNAL START: " + missing + " (" + archiveDir + ", " + archiveDir.getUsableSpace()
                    + " bytes free). This member has not joined the cluster and its log is unchanged; it stops, and its"
                    + " next start tries again.";
            failApplicationCallback();
            System.err.println(line);
            failFast.run();
            throw new IllegalStateException(line);
        }
        journalStartProven = moneyJournal != null && orderJournal != null;
    }

    /** Restores after which the money journal could not be read. */
    private volatile long moneyJournalTailUnreadable;
    /** Records missing in this member's money journal as its restore found it; -1: not readable. */
    private volatile long moneyJournalHoleRecords;
    /** The one hole this member may run with; null: none. Set before launch. */
    private com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range acceptedMoneyJournalHole;

    void acceptMoneyJournalHole(final com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range hole) {
        acceptedMoneyJournalHole = hole;
    }

    /** After a full image: whether the journals go with a state that lies above this member's own log. */
    private void checkJournalsBeyondLogAfterFullRestore() {
        if (cluster == null || moneyJournal == null && orderJournal == null) {
            return;
        }
        final JournalBeyondLogRule rule = beyondLogRule();
        try (io.aeron.archive.client.AeronArchive archive =
                     io.aeron.archive.client.AeronArchive.connect(cluster.context().archiveContext().clone())) {
            final String refusal = rule.refusal(archive, cluster.logPosition(), engine.getJournalSeq(),
                    engine.getEventSeq(), engine.recordedGenesisId(), "full image");
            if (refusal != null) {
                throw rule.refused(archive, refusal);
            }
        }
    }

    private JournalBeyondLogRule beyondLogRule() {
        return new JournalBeyondLogRule(org.agrona.concurrent.SystemNanoClock.INSTANCE, tailReadBudget,
                java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(snapshotModeSettings.journalTailRestoreBudgetMs()),
                cluster.context().clusterDir(), moneyJournal != null, orderJournal != null);
    }

    /** After the member's own full image: the local money journal against the restored journalSeq. */
    private void checkMoneyJournalAfterFullRestore() {
        if (cluster == null || moneyJournal == null) {
            return;
        }
        if (engine.getJournalSeq() <= 0) {
            checkMoneyJournal(null, 0, "full image");
            return;
        }
        com.openexchange.core.infrastructure.journal.MoneyJournalTail.Result tail;
        io.aeron.archive.client.AeronArchive archive = null;
        try {
            archive = io.aeron.archive.client.AeronArchive.connect(cluster.context().archiveContext().clone());
            tail = ShadowRestore.readJournalTail(archive.context().aeron(), archive,
                    org.agrona.concurrent.SystemNanoClock.INSTANCE, snapshotModeSettings, snapshotModeCounters,
                    com.openexchange.core.infrastructure.journal.MoneyJournalTail.memory(), tailReadBudget,
                    System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(
                            snapshotModeSettings.journalTailRestoreBudgetMs()));
        } catch (final RuntimeException failed) {
            tail = new com.openexchange.core.infrastructure.journal.MoneyJournalTail.Unknown(failed.toString());
        } finally {
            org.agrona.CloseHelper.quietClose(archive);
        }
        checkMoneyJournal(tail, engine.getJournalSeq(), "full image");
    }

    private void checkMoneyJournal(final com.openexchange.core.infrastructure.journal.MoneyJournalTail.Result tail,
                                   final long restoredSeq, final String path) {
        if (tail == null) {
            MoneyJournalRestoreRule.checkWithoutRestore(acceptedMoneyJournalHole);
            return;
        }
        final java.util.concurrent.atomic.AtomicReference<io.aeron.archive.client.AeronArchive> client =
                new java.util.concurrent.atomic.AtomicReference<>();
        final java.util.function.Supplier<io.aeron.archive.client.AeronArchive> archive = () -> {
            if (client.get() == null) {
                client.set(io.aeron.archive.client.AeronArchive.connect(cluster.context().archiveContext().clone()));
            }
            return client.get();
        };
        try {
            final MoneyJournalRestoreRule.Outcome outcome = MoneyJournalRestoreRule.check(tail,
                    () -> new com.openexchange.core.infrastructure.journal.MoneyJournalTail(
                            archive.get().context().aeron(), archive.get(),
                            org.agrona.concurrent.SystemNanoClock.INSTANCE,
                            com.openexchange.core.infrastructure.journal.MoneyJournalTail.newTail(), tailReadBudget)
                            .holes(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(
                                    snapshotModeSettings.journalTailRestoreBudgetMs())),
                    restoredSeq, path, acceptedMoneyJournalHole, () -> {
                        try {
                            return MoneyJournalRestoreRule.olderState(archive.get(), cluster.context().clusterDir());
                        } catch (final RuntimeException failed) {
                            return "this member could not read whether it can (" + failed + ").";
                        }
                    });
            moneyJournalHoleRecords = outcome.holeRecords();
            if (!outcome.readable()) {
                moneyJournalTailUnreadable = moneyJournalTailUnreadable + 1;
            }
        } finally {
            org.agrona.CloseHelper.quietClose(client.get());
        }
    }

    /**
     * After the member's own full image: the local journal against the restored eventSeq, through a client of this
     * member's archive, before the log replay emits anything.
     */
    private void checkOrderJournalAfterFullRestore() {
        if (cluster == null || orderJournal == null || engine.getEventSeq() <= 0) {
            return;
        }
        io.aeron.archive.client.AeronArchive archive = null;
        try {
            archive = io.aeron.archive.client.AeronArchive.connect(cluster.context().archiveContext().clone());
            orderJournalRule().afterRestore(archive.context().aeron(), archive, engine.recordedGenesisId(),
                    engine.getEventSeq(), "full image");
        } catch (final RuntimeException unreadable) {
            orderJournalRule().unreadable(engine.getEventSeq(), "full image", unreadable.toString());
        } finally {
            org.agrona.CloseHelper.quietClose(archive);
        }
    }

    /** The id of this member's own archive, known once that archive is launched (read at each full snapshot). */
    void ownArchiveId(final java.util.function.LongSupplier archiveId) {
        this.ownArchiveId = java.util.Objects.requireNonNull(archiveId, "archiveId");
    }

    /** The archive boot of this member (its /metrics series and loss flag); null in a rig without one. */
    private volatile CoreArchiveBoot archiveBoot;

    /**
     * Set by the launcher before launch: the archive boot of this member, whose counters and loss flag /metrics and
     * /health carry. Null in a rig that launches no archive through it.
     */
    void archiveBoot(final CoreArchiveBoot boot) {
        this.archiveBoot = boot;
        journalCut(boot.journalCut());
    }

    /** The cuts of this member's journals that no loaded state was compared with; null in a rig without a boot. */
    private JournalCut journalCut;

    void journalCut(final JournalCut cut) {
        this.journalCut = cut;
    }

    /** The state is loaded and nothing is replayed yet: a journal that was cut must reach it ({@link JournalCut}). */
    private void checkJournalCut() {
        if (journalCut == null) {
            return;
        }
        final String refusal = journalCut.refusal(engine.getJournalSeq(), engine.getEventSeq(),
                acceptedMoneyJournalHole);
        if (refusal != null) {
            String older;
            try (io.aeron.archive.client.AeronArchive archive =
                         io.aeron.archive.client.AeronArchive.connect(cluster.context().archiveContext().clone())) {
                older = MoneyJournalRestoreRule.olderState(archive, cluster.context().clusterDir());
            } catch (final RuntimeException failed) {
                older = "this member could not read whether it can (" + failed + ").";
            }
            throw new JournalRefused(refusal + ". This member stops and is not restarted. What to do, in this order: (1) go"
                    + " back to an older snapshot, from which the log writes them: " + older + " (2) Reseed this member"
                    + " from a healthy one. Set the old folders aside, do not delete them.");
        }
        try {
            journalCut.compared();
        } catch (final java.io.IOException kept) {
            System.err.println("ERROR the mark of a compared journal cut was not removed, the next start compares again: "
                    + kept);
        }
    }

    /** The log recording watchdog of this member (its /metrics series); null until it runs and in a rig without one. */
    private volatile LogRecordingWatchdog logRecording;

    /** What the leader last said is committed, on a member that follows one; else -1. Any thread. */
    long leaderCommitPosition() {
        final com.openexchange.cluster.ConsensusReadiness readinessNow = consensusReadiness;
        final com.openexchange.cluster.ConsensusReadiness.LeaderCheckpoint leader =
                readinessNow == null ? null : readinessNow.leader();
        return leader == null ? -1 : leader.position();
    }

    /** Set by the launcher once the archive and the consensus module run. */
    void logRecording(final LogRecordingWatchdog watchdog) {
        this.logRecording = watchdog;
    }

    // ---------------------------------------------------------------- config-status.json (node-local, decides nothing)

    /**
     * This member's config-status writer: its own thread writes {@code config-status.json} into the cluster directory
     * from values the apply thread builds out of replicated state. Started in onStart before the snapshot load; null
     * before that or when it could not start. Nothing in the cluster reads the file back.
     */
    private volatile com.openexchange.core.infrastructure.status.ConfigStatusWriter configStatusWriter;
    /** The immutable copy for node probes, independent of the asynchronous file writer. */
    private volatile com.openexchange.core.infrastructure.status.ConfigStatus recordedConfig;
    /** Config-status values this thread could not hand over (no writer, or building the value threw). */
    private volatile long configStatusDropped;
    /** Failures of writers this member closed (onTerminate), so the counter never goes back. */
    private volatile long configStatusClosedFailures;
    /** Accepted config entries this thread has seen (apply thread only; tells a restore whether its tail applied one). */
    private long configAppliedEntries;

    /** Test seam: the writer this service hands its values to instead of the one onStart starts. */
    void configStatusWriter(final com.openexchange.core.infrastructure.status.ConfigStatusWriter writer) {
        this.configStatusWriter = writer;
    }

    com.openexchange.core.infrastructure.status.ConfigStatusWriter configStatusWriter() {
        return configStatusWriter;
    }

    /**
     * Failed or dropped config-status writes on this member: the writers' failures, values never handed over, and
     * listener calls the engine caught.
     */
    long configStatusFailures() {
        final com.openexchange.core.infrastructure.status.ConfigStatusWriter w = configStatusWriter;
        return configStatusDropped + configStatusClosedFailures + (w == null ? 0L : w.failures())
                + engine.configAppliedListenerFailures();
    }

    /**
     * Apply thread, after an accepted config entry: the recorded config with that entry's position and cluster time,
     * handed to the writer. Never throws into the apply (the engine is not affected by anything here).
     */
    private void onConfigApplied(final com.openexchange.core.domain.CoreConfigReportView recorded, final long logPosition,
                                 final long timestamp) {
        configAppliedEntries++;
        submitConfigStatus(recorded, timestamp, logPosition);
    }

    /**
     * After a snapshot load: the recorded config the image restored, when no tail entry of the load already applied
     * one. The snapshot does not carry the entry that last changed the config, so {@code appliedAt} and
     * {@code logPosition} are written as null (unknown), never as the image's own position or time.
     */
    private void submitRestoredConfigStatus() {
        submitConfigStatus(engine.configReport(), null, null);
    }

    /** {@code timestamp} in the cluster's time unit, as the log carries it. */
    private void submitConfigStatus(final com.openexchange.core.domain.CoreConfigReportView recorded, final Long timestamp,
                                    final Long logPosition) {
        com.openexchange.core.infrastructure.status.ConfigStatus status = null;
        try {
            status = com.openexchange.core.infrastructure.status.ConfigStatus.of(recorded, timestamp, logPosition);
            recordedConfig = status;
            if (status == null) {
                return; // nothing recorded: a virgin member writes nothing
            }
            final com.openexchange.core.infrastructure.status.ConfigStatusWriter w = configStatusWriter;
            if (w == null) {
                configStatusDropped++;
                return;
            }
            w.submit(status);
        } catch (final Throwable t) {
            // Clear the old value on a capture failure. A writer failure leaves the current copy intact.
            recordedConfig = status;
            configStatusDropped++;
            System.err.println("[CONFIG-STATUS] not handed to the writer: " + t);
        }
    }

    /** onStart, before the snapshot load: this member's writer on its cluster directory (loud, never fatal). */
    private void startConfigStatusWriter(final Cluster cluster) {
        if (configStatusWriter != null) {
            return;
        }
        try {
            configStatusWriter = com.openexchange.core.infrastructure.status.ConfigStatusWriter.start(
                    cluster.context().clusterDir().toPath(), memberId(),
                    () -> com.openexchange.cluster.BuildInfo.of(CoreClusteredService.class).build());
        } catch (final Throwable t) {
            System.err.println("CORE CRITICAL: the config-status writer did not start: no config-status.json on this"
                    + " member: " + t);
        }
    }

    /** The archive boot's series, rendered per scrape (the loss gauge reads the flag file each time). */
    private String archiveBootMetrics() {
        final CoreArchiveBoot boot = archiveBoot;
        return boot == null ? "" : boot.metrics();
    }

    private String logRecordingMetrics() {
        final LogRecordingWatchdog watchdog = logRecording;
        return watchdog == null ? "" : watchdog.metrics();
    }

    /** How long records of each journal have waited for this member's archive. */
    private String journalRecordingMetrics() {
        return (moneyJournal == null ? "" : moneyJournal.recordingMetrics())
                + (orderJournal == null ? "" : orderJournal.recordingMetrics());
    }

    // What this node answers about ITSELF, for whatever supervises it. The
    // money ledger has no external supervisor in the open deployment, so the
    // orchestrator's two questions are answered here: kill me (/health), and
    // may you move on to the next member (/ready). The second one is the one
    // that costs quorum when it lies, so it is deliberately pessimistic.
    private final com.openexchange.cluster.NodeReadiness readiness =
            new com.openexchange.cluster.NodeReadiness();
    private com.openexchange.cluster.NodeEndpoint nodeEndpoint;
    /** The probe endpoint's port, computed and checked by {@code ClusterConfig.create}; 0 until then. */
    private volatile int nodeEndpointPort;
    private volatile boolean externalDriver;
    private com.openexchange.cluster.ConsensusReadiness consensusReadiness;
    // Per-message service-thread cost (apply vs drain), per-template cost and the last snapshot's
    // size/timings, served as /metrics by the node endpoint. Plain writes on this thread only; see
    // CoreNodeMetrics for the publish/acquire visibility contract.
    private final com.openexchange.core.infrastructure.metrics.CoreNodeMetrics nodeMetrics =
            new com.openexchange.core.infrastructure.metrics.CoreNodeMetrics();
    // Aeron can reenter doBackgroundWork via idle() before the callback returns.
    // Its logPosition is already the new event's position at that point.
    private int applicationCallbackDepth;
    private boolean applicationCallbackFailed;

    /**
     * The fail-fast exit for an apply failure (port of the ME's 23090c6 fence). The default is
     * {@link Runtime#halt(int)}, NOT {@link System#exit(int)}: every caller runs on the cluster SERVICE
     * thread, and this process's shutdown hooks (the Aeron teardown chain) await that very thread, so
     * exit() from here deadlocks into a zombie (observed live on the ME, 2026-08-23: alive, HEALTHY,
     * processing nothing, TERM-immune). halt() skips the hooks; skipping graceful teardown is correct
     * because a node whose apply failed must not reach peers anyway, recovery is restart + replay.
     * Callers log their evidence BEFORE invoking the seam. Package-private so tests swap a recorder in.
     */
    Runnable failFast = CoreClusteredService::failFastHalt;

    /** Production default of {@link #failFast}; static so the forked-JVM test runs the exact path. */
    static void failFastHalt() {
        Runtime.getRuntime().halt(1);
    }

    /**
     * The second fail-fast seam (S4 R-A6): the recorded behaviour or wire ceiling is one this jar cannot run, which a
     * restart cannot fix, so the exit is 78 ({@code EngineLifecycle.EXIT_CONFIG}, never restarted by the units). The
     * CRITICAL line is logged before it, as for {@link #failFast}; everything else keeps exit 1. Package-private so
     * tests swap a recorder in.
     */
    Runnable failFastIncompatible = CoreClusteredService::failFastIncompatibleHalt;

    /** Production default of {@link #failFastIncompatible}. */
    static void failFastIncompatibleHalt() {
        System.out.flush();
        System.err.flush();
        Runtime.getRuntime().halt(com.openexchange.cluster.EngineLifecycle.EXIT_CONFIG);
    }

    /** The member version the contexts carry, set by {@code ClusterConfig}; {@code /ready} reports it. */
    private volatile com.openexchange.cluster.MemberCompat memberCompat = CoreMemberCompat.own();
    /** The capability tokens of {@code /health} and {@code /ready}; built at the endpoint's start. */
    private volatile com.openexchange.cluster.MemberCompat.Capabilities capabilities;

    /** {@code ClusterConfig} only: the version every context of this member carries. */
    void memberCompat(final com.openexchange.cluster.MemberCompat own) {
        this.memberCompat = java.util.Objects.requireNonNull(own, "own");
    }

    /** The version this member's contexts carry. */
    public com.openexchange.cluster.MemberCompat memberCompat() {
        return memberCompat;
    }

    /** Service thread: the recorded values the capability tokens print (allocates only when one changed). */
    private void publishRecorded() {
        final com.openexchange.cluster.MemberCompat.Capabilities c = capabilities;
        if (c != null) {
            c.publish(engine.recordedBehaviorVersion(), engine.recordedMaxWireVersion(),
                    engine.recordedGenesisId() != 0);
        }
    }

    // The consensus module's authorisation table, the instance ClusterConfig installed; null when the
    // service runs without ClusterConfig (in-process tests), then the denial gauge reads 0.
    private volatile com.openexchange.cluster.auth.ClassAuthorisationService sessionAuthorisation;

    /** Wired before launch by ClusterConfig with the instance its authorisation supplier returns. */
    public void sessionAuthorisation(final com.openexchange.cluster.auth.ClassAuthorisationService authorisation) {
        this.sessionAuthorisation = authorisation;
    }

    /**
     * The readers that open a session to a peer's archive: the retention floor's read of the leader's log start, the
     * running shadow puller with the leader's remote floor, and the startup pull (3b). ClusterConfig builds them around
     * this member's REPLICA credential ({@code CORE_AUTH_CREDENTIAL}); the service hands them their inputs and never
     * holds the credential.
     */
    interface PeerArchiveReaders {
        /** {@code pruner} with its retention floor armed: a follower reads the leader's log start. */
        com.openexchange.cluster.SnapshotLogPruner retentionFloor(com.openexchange.cluster.SnapshotLogPruner pruner,
                                                                  com.openexchange.cluster.ClusterMemberPositions positions,
                                                                  java.util.function.BooleanSupplier isLeader);

        /** The member's shadow housekeeping: {@link MemberShadowHousekeeping}'s inputs but the credential. */
        MemberShadowHousekeeping shadowHousekeeping(java.io.File clusterDir, io.aeron.archive.client.AeronArchive.Context archiveContext,
                                                    int clusterId, SnapshotModeSettings settings,
                                                    SnapshotModeCounters snapshotModeCounters,
                                                    com.openexchange.cluster.shadow.ShadowCounters shadowCounters,
                                                    com.openexchange.cluster.shadow.ShadowVerdicts verdicts,
                                                    com.openexchange.cluster.shadow.ShadowHousekeeping.Counters counters,
                                                    java.util.function.LongSupplier genesisId,
                                                    org.agrona.ErrorHandler fatalErrors,
                                                    com.openexchange.cluster.shadow.ShadowPullSettings pullSettings,
                                                    String responseHost, java.util.function.BooleanSupplier leaderNow,
                                                    String pullerThreadName);

        /** The startup pull (3b): {@link ShadowRestore.StartupPull}'s inputs but the credential. */
        ShadowRestore.StartupPull startupPull(com.openexchange.cluster.shadow.ShadowPullSettings settings,
                                              String responseHost, java.util.function.BooleanSupplier leaderNow,
                                              java.util.function.Consumer<String> status,
                                              java.util.function.Consumer<com.openexchange.cluster.shadow.ShadowPuller> created);
    }

    // Wired before launch by ClusterConfig. Null only when the service runs without ClusterConfig (in-process tests):
    // then the pruner refuses to arm, loudly, and the startup pull runs only when it is disabled.
    private volatile PeerArchiveReaders peerArchiveReaders;

    /** Wired before launch by ClusterConfig with the readers it built around this member's REPLICA credential. */
    void peerArchiveReaders(final PeerArchiveReaders readers) {
        this.peerArchiveReaders = java.util.Objects.requireNonNull(readers, "readers");
    }

    /** The readers ClusterConfig wired; null until it did. */
    PeerArchiveReaders peerArchiveReaders() {
        return peerArchiveReaders;
    }

    private PeerArchiveReaders requirePeerArchiveReaders() {
        final PeerArchiveReaders r = peerArchiveReaders;
        if (r == null) {
            throw new IllegalStateException("no peer-archive readers: ClusterConfig.create wires them; a peer's"
                    + " archive admits no session without this member's credential");
        }
        return r;
    }

    /** Wired before launch; the context owns the same-process consensus evidence. */
    public void readinessConsensus(final io.aeron.cluster.ConsensusModule.Context context) {
        consensusReadiness = new com.openexchange.cluster.ConsensusReadiness(context, readiness);
        consensusContext = context;
    }

    /**
     * Test seam (the leader gate's negative control): the puller is handed a role that never reads LEADER. Production
     * never sets it.
     */
    volatile boolean pullLeaderGateOff;

    /** The shadow puller's leader gate: the service's role only (true while LEADER). */
    boolean leaderNow() {
        return isLeader && !pullLeaderGateOff;
    }

    /**
     * This node's archive control endpoint {@code host:port}, read from the members table ClusterConfig gave the
     * consensus module (node-local configuration, never replicated state); null when there is none.
     */
    private String ownArchiveEndpoint() {
        final io.aeron.cluster.ConsensusModule.Context ctx = consensusContext;
        if (ctx == null || ctx.clusterMembers() == null) {
            return null;
        }
        final int memberId = ctx.clusterMemberId();
        for (final io.aeron.cluster.ClusterMember m : io.aeron.cluster.ClusterMember.parse(ctx.clusterMembers())) {
            if (m.id() == memberId) {
                return m.archiveEndpoint();
            }
        }
        return null;
    }

    /**
     * The {@code SHADOW_PULL_*} rows for this node: checked against its own archive endpoint (a source list that names
     * it is a refusal, the boot guard's row 3); disabled with a CRITICAL line when this node has no members table.
     */
    private com.openexchange.cluster.shadow.ShadowPullSettings pullSettings() {
        final com.openexchange.cluster.shadow.ShadowPullSettings ps = snapshotModeSettings.pullSettings();
        if (!ps.enabled()) {
            return ps;
        }
        final String own = ownArchiveEndpoint();
        if (own == null) {
            System.err.println("[SHADOW-PULL] CRITICAL: no members table names this node's archive endpoint: the"
                    + " puller stays disabled");
            return com.openexchange.cluster.shadow.ShadowPullSettings.disabled();
        }
        return snapshotModeSettings.pullSettingsFor(own);
    }

    /** This node's host (the listing clients' response channel when no response endpoint is set). */
    private String pullHost() {
        final String own = ownArchiveEndpoint();
        final int colon = own == null ? -1 : own.lastIndexOf(':');
        return colon <= 0 ? "localhost" : own.substring(0, colon);
    }

    // What makes this cluster snapshot itself with no admin gateway running.
    // The core is the engine this was missing on: nothing ever triggered its
    // snapshots, so its log grew from the day it shipped until /dev/shm was full
    // and the money path stopped for seventeen hours (2026-07-25).
    private final com.openexchange.cluster.SnapshotCadence snapshotCadence =
            com.openexchange.cluster.SnapshotCadence.fromEnv();
    // ...and what turns the snapshot into reclaimed disk on THIS node.
    private volatile com.openexchange.cluster.SnapshotLogPruner logPruner;
    // The journal retention thread (kit): purges this member's money and order journal recordings behind their
    // registered readers. Its own thread and archive session; it does not depend on the log pruner.
    private volatile com.openexchange.cluster.journal.JournalRetentionAgent journalRetention;
    // Why the journal retention thread did not start; null when it started (or onStart has not run yet).
    private volatile String journalRetentionStartFailure;
    /** Why no log pruner runs: it did not start, or a setting switched it off; null while one does. */
    private volatile String logPrunerStartFailure;
    // Aeron's duty-cycle and snapshot-duration counters as /metrics series (kit): its own daemon thread and its own
    // read-only mapping of the media driver's counters file. Null when it did not start.
    private volatile com.openexchange.cluster.StallMetrics stallMetrics;
    /** The id of this member's own archive, from the archive context its launcher concluded ({@link ClusterConfig}). */
    private volatile java.util.function.LongSupplier ownArchiveId = () -> Aeron.NULL_VALUE;
    /** Bounded wait for a wedged snapshot publication (all chunks share one deadline), plus the time its bytes need. */
    private static final long SNAPSHOT_OFFER_DEADLINE_MS = 30_000;
    /** Bounded wait for the archive to ingest the published snapshot bytes, plus the time they need. */
    private static final long SNAPSHOT_RECORD_DEADLINE_MS = 10_000;

    // ==================== cluster time unit ====================

    // The configured unit (CLUSTER_TIME_UNIT), set by ClusterConfig.create before launch. It picked the consensus
    // module's clock and is cross-checked here; a bind without it halts (a service nobody configured binds nothing).
    private volatile com.openexchange.cluster.time.ClusterTimeUnitSetting clusterTimeUnit;
    // The readiness reason of a named halt (cluster-time-unit) that the callback latch must not overwrite.
    private volatile String namedHaltReason;
    // SWEEP_PERIOD_MS, SWEEP_FLOOR_MS, EGRESS_DRAIN_BACKSTOP_MS, LIVENESS_TICK_MS and EGRESS_REPORT_INTERVAL_MS in cluster units,
    // converted once at the bind.
    private long sweepPeriod;
    private long sweepFloor;
    /** Leader only, and only when the next sweep comes: what a sweep pops is decided by its log entry alone. */
    private long sweepPace;
    private long drainBackstop;
    private long livenessTick;
    private long egressReportInterval;

    /** Set by {@code ClusterConfig.create} before launch: the configured cluster time unit, cross-checked at the bind. */
    void clusterTimeUnit(final com.openexchange.cluster.time.ClusterTimeUnitSetting setting) {
        this.clusterTimeUnit = java.util.Objects.requireNonNull(setting, "setting");
    }

    /** The bound cluster time (null before the bind). */
    public com.openexchange.cluster.time.ClusterTime clusterTime() {
        return applier.clusterTime();
    }

    /** What bound the cluster time ({@code snapshot} or {@code term N event}); null before the bind. */
    public String clusterTimeSource() {
        return applier.clusterTimeSource();
    }

    /**
     * Bind the unit the log reports ({@code cluster.timeUnit()} after a snapshot load, or a term event's unit), and
     * re-check it at every later term event. A unit other than the configured one, or than the one already bound,
     * halts this member FATAL (exit 1) with the {@code [CLUSTER-TIME]} text; nothing after it is applied.
     */
    void bindClusterTime(final TimeUnit reported, final String source) {
        final com.openexchange.cluster.time.ClusterTimeUnitSetting configured = clusterTimeUnit;
        if (configured == null) {
            haltClusterTime("[CLUSTER-TIME] log unit " + reported + " reported with no configured unit ("
                    + com.openexchange.cluster.time.ClusterTimeUnitSetting.ENV + " was never applied to this service)"
                    + " (" + source + ")");
        }
        final String mismatch = configured.mismatch(reported);
        if (mismatch != null) {
            haltClusterTime(mismatch + " (" + source + ")");
        }
        final boolean first = applier.clusterTime() == null;
        try {
            applier.bindClusterTime(reported, source);
        } catch (final IllegalStateException refused) {
            haltClusterTime(refused.getMessage());
        }
        if (first) {
            final com.openexchange.cluster.time.ClusterTime bound = applier.clusterTime();
            applier.countLimitRefusalsFrom(System.currentTimeMillis());
            sweepPeriod = bound.millis(SWEEP_PERIOD_MS);
            sweepFloor = bound.millis(SWEEP_FLOOR_MS);
            sweepPace = sweepPeriod;
            drainBackstop = bound.millis(EGRESS_DRAIN_BACKSTOP_MS);
            livenessTick = bound.millis(LIVENESS_TICK_MS);
            egressReportInterval = bound.millis(EGRESS_REPORT_INTERVAL_MS);
            System.out.println("[CLUSTER-TIME] bound " + reported + " from the " + source);
        }
    }

    /** A log entry before the bind: impossible on Aeron (the unit comes first), halted by name. */
    private void requireClusterTime(final String entry) {
        if (applier.clusterTime() == null) {
            haltClusterTime("[CLUSTER-TIME] " + entry + " before the cluster time unit was bound (no snapshot and no"
                    + " term event)");
        }
    }

    /** Log the text, latch, mark the node not ready, run the FATAL seam (exit 1); throws so the caller stops. */
    private void haltClusterTime(final String text) {
        System.err.println("FATAL " + text);
        namedHaltReason = "cluster-time-unit";
        applicationCallbackFailed = true;
        readiness.unavailable(namedHaltReason);
        failFast.run();
        throw new ClusterTimeHalt(text);
    }

    /**
     * (R0 on the core, the pattern of {@link #restoreFromImage} and the ME's haltPrincipalLess): the
     * applier threw the kit's PrincipalLessSessionException (a principal-less SessionOpen, a frame from an id the
     * registry does not hold, or a restored principal-less session). Print the CRITICAL line, close readiness in this
     * callback, stop the process; the caller rethrows (test hooks may return, the production halt does not).
     */
    private void haltPrincipalLess(final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
        failApplicationCallback();
        System.err.println(principalLess.getMessage());
        failFast.run();
    }

    /**
     * The sessions the container restored before onStart (Aeron's own snapshot) go through the kit
     * gate at the log position every member shares. Package-private for CoreSessionAuthorityTest.
     */
    void checkRestoredSessions(final Cluster cluster) {
        try {
            cluster.forEachClientSession(session -> com.openexchange.cluster.auth.PrincipalGate.requireClass(
                    session.encodedPrincipal(), "restored session", session.id(), cluster.logPosition()));
        } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
            haltPrincipalLess(principalLess);
            throw principalLess;
        }
    }

    @Override
    public void onStart(Cluster cluster, Image snapshotImage) {
        ensureApplicationHealthy();
        applicationCallbackDepth++;
        try {
            LongWork.serving(this::serveClient, () -> applyOnStart(cluster, snapshotImage));
        } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException halted) {
            throw halted; // R0 already logged, fenced and ran failFast
        } catch (final ClusterTimeHalt halted) {
            throw halted; // already logged, latched and ran failFast
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
    }

    /** This service's Aeron client has no thread of its own: a long image serves it on the way ({@link LongWork}). */
    private void serveClient() {
        final org.agrona.concurrent.AgentInvoker invoker = cluster.aeron().conductorAgentInvoker();
        if (invoker != null) {
            invoker.invoke();
        }
    }

    private void applyOnStart(Cluster cluster, Image snapshotImage) {
        this.cluster = cluster;
        wireProducer();
        if (consensusReadiness != null) { consensusReadiness.start(cluster.aeron()); }
        this.idleStrategy = cluster.idleStrategy();
        this.isLeader = cluster.role() == Cluster.Role.LEADER;
        nodeMetrics.setRole(cluster.role().code());
        final java.util.function.IntFunction<com.openexchange.core.domain.CoreEventSink> writers =
                CoreEventPublisher.writers(this::enqueueEgress);
        livePublisher = version -> writers.apply(egressVersions.applyAsInt(version));
        applier.setEventSinks(livePublisher);
        recordedConfig = null;
        startConfigStatusWriter(cluster);
        if (snapshotImage != null) {
            // The container read the unit from the snapshot before onStart: bound (or the member halts) before the
            // image or a shadow tail is applied. Without a snapshot the first term event, which precedes every
            // session message and timer, binds it.
            bindClusterTime(cluster.timeUnit(), "snapshot");
            loadSnapshot(snapshotImage);
        } else {
            try {
                MoneyJournalRestoreRule.checkWithoutRestore(acceptedMoneyJournalHole);
                checkJournalCut();
            } catch (final JournalRefused refused) {
                throw restoreFailed(refused, 0);
            }
        }
        restoredState(restoredAhead);
        startJournals();
        awaitJournalsListed(cluster);
        checkRestoredSessions(cluster);
        publishedGenesisId = new CoreShadowIdentity(engine).genesisId();
        capabilities = CoreMemberCompat.capabilities(memberCompat,
                externalDriver);
        publishRecorded();
        startNodeEndpoint();
        startDurability(cluster);
        startJournalRetention(cluster);
        startStallMetrics(cluster);
        // Started, not ready: the snapshot is loaded but the log replay may
        // still be running. Readiness waits for current consensus and application evidence.
        readiness.started();
    }

    /**
     * The producer's static inputs from the consensus context: the members table (designation, the leader's archive
     * endpoint) and the log channel's receiver window (the window guard's {@code W}).
     */
    private void wireProducer() {
        final io.aeron.cluster.ConsensusModule.Context ctx = consensusContext;
        if (ctx == null) {
            return; // in-process unit tests without ClusterConfig: the producer stays unarmed
        }
        shadowProducer.members(ctx.clusterMembers());
        shadowProducer.receiverWindow(logReceiverWindow(ctx.logChannel()));
    }

    /** True while the consensus module's state counter reads SNAPSHOT (false when there is no context). */
    private boolean consensusModuleInSnapshot() {
        final io.aeron.cluster.ConsensusModule.Context ctx = consensusContext;
        final io.aeron.Counter state = ctx == null ? null : ctx.moduleStateCounter();
        return state != null && !state.isClosed()
                && state.get() == io.aeron.cluster.ConsensusModule.State.SNAPSHOT.code();
    }

    /**
     * The receiver window the log image gets: {@code min(rcv-wnd, term-length / 2)} from the log channel URI. Without
     * {@code rcv-wnd} on the URI (a test rig's channel) the bound is {@code term-length / 2}, said in one line.
     */
    static long logReceiverWindow(final String logChannel) {
        final io.aeron.ChannelUri uri = io.aeron.ChannelUri.parse(logChannel);
        final String term = uri.get(io.aeron.CommonContext.TERM_LENGTH_PARAM_NAME);
        final long termLength = term == null ? 16L * 1024 * 1024 : org.agrona.SystemUtil.parseSize("term-length", term);
        final String wnd = uri.get(io.aeron.CommonContext.RECEIVER_WINDOW_LENGTH_PARAM_NAME);
        if (wnd == null) {
            System.out.println("[SHADOW-PRODUCER] the log channel has no rcv-wnd: the window guard uses term-length/2 = "
                    + termLength / 2 + " B as W");
            return termLength / 2;
        }
        return Math.min(org.agrona.SystemUtil.parseSize("rcv-wnd", wnd), termLength / 2);
    }

    /**
     * What this node exposes about itself beyond liveness. Suppliers run on the endpoint thread and
     * read plain longs or Aeron counters; nothing here can block the service thread. The histogram
     * and snapshot series come from {@code nodeMetrics} itself.
     */
    private com.openexchange.core.infrastructure.metrics.CoreMetricsBody metricsBody() {
        return new com.openexchange.core.infrastructure.metrics.CoreMetricsBody(nodeMetrics)
                .gauge("core_catalog_genesis_id", "Recorded catalog genesis or zero for fixed markets",
                        () -> { final var s = recordedConfig; return s != null && s.behaviourVersion() >= 5 ? s.genesisId() : 0L; })
                .gauge("core_catalog_assets", "Recorded catalog asset count or zero for fixed markets",
                        () -> { final var s = recordedConfig; return s != null && s.behaviourVersion() >= 5 ? s.assets().size() : 0L; })
                .text(capacityMetrics::text)
                .gauge("core_last_applied_trade_id", "Settlement high-water (dense ME tradeId) applied by this ledger",
                        engine::getLastAppliedTradeId)
                .gauge("core_consume_position", "ME settlement-journal egressSeq watermark this ledger has applied",
                        engine::getConsumePosition)
                .gauge("core_journal_seq", "Money journal sequence (last entry written)", engine::getJournalSeq)
                .gauge("core_money_journal_enabled", "1 if the money journal is armed on this ledger, else 0",
                        () -> engine.isMoneyJournalEnabled() ? 1 : 0)
                .counter("core_money_journal_off_refused_total", "SetMoneyJournal off refused because the money journal"
                        + " has records", engine::moneyJournalOffRefused)
                .counter("core_money_journal_backpressure_events", "Money records that found the journal ring full",
                        () -> moneyJournal == null ? 0 : moneyJournal.backpressureEvents())
                .counter("core_money_journal_tail_unreadable_total", "Restores after which this member's money journal"
                        + " tail could not be read (whether it holds every record of the restored state is unknown)",
                        () -> moneyJournalTailUnreadable)
                .gauge("core_money_journal_hole_records", "Records missing inside this member's money journal, as its"
                        + " last start found it (accepted or not); 0 = none, -1 = not readable",
                        () -> moneyJournalHoleRecords)
                .gauge("core_journal_start_proven", "1 once this start saw the new recordings of both the money and the"
                        + " order journal listed in the archive and the archive's catalog on the disk, before the member"
                        + " went on in the log; 0 before that, and when one of the two is not written. It is about this"
                        + " start only and does not say that no record is missing",
                        () -> journalStartProven ? 1 : 0)
                .gauge("core_order_journal_seq", "Order journal sequence (the engine's eventSeq)", engine::getEventSeq)
                .gauge("core_order_journal_recorded_seq", "Newest order journal record written to this member's archive",
                        () -> orderJournal == null ? -1 : orderJournal.recordedSeq())
                .gauge("core_order_journal_ring_used_bytes", "Bytes waiting in the order journal ring",
                        () -> orderJournal == null ? -1 : orderJournal.ringUsedBytes())
                .counter("core_order_journal_backpressure_events", "Order events that found the journal ring full",
                        () -> orderJournal == null ? 0 : orderJournal.backpressureEvents())
                .counter("core_order_journal_connect_failures", "Failed connects of the order journal writer to the archive",
                        () -> orderJournal == null ? 0 : orderJournal.connectFailures())
                .counter("core_order_journal_holes_total", "Restores that found this member's order journal behind the"
                        + " restored state (a hole this member cannot regenerate)",
                        () -> orderJournal == null ? 0 : orderJournal.holesTotal())
                .counter("core_order_journal_tail_unreadable_total", "Restores after which this member's order journal"
                        + " tail could not be read (no hole declared, none excluded; shown as unknown on /health)",
                        () -> orderJournal == null ? 0 : orderJournal.tailUnreadableTotal())
                .counter("core_order_journal_publication_lost_total", "Order journal publications found closed under"
                        + " the writer (dropped and reconnected; the record stays in the ring)",
                        () -> orderJournal == null ? 0 : orderJournal.publicationLosses())
                .gauge("core_order_journal_lag_at_snapshot_events", "Order events not yet recorded when the last snapshot began (it waited for them)",
                        () -> orderJournal == null ? -1 : orderJournal.lagAtSnapshotEvents())
                .gauge("core_archive_replays_active", "Replays active on this member's archive (the replay-count probe)",
                        this::archiveReplaysActive)
                .counter("core_config_status_writes_total",
                        "config-status.json files this member wrote (after a snapshot load and each accepted config entry)",
                        () -> { final var w = configStatusWriter; return w == null ? 0L : w.writes(); })
                .counter("core_config_status_write_failures_total",
                        "config-status.json writes that failed or were never handed to the writer (the cluster is not"
                                + " affected; the file is stale until the next config entry)",
                        this::configStatusFailures)
                .counter("core_settle_faults_total",
                        "Settle legs that could not draw fully from their order hold (MUST be alerted on)",
                        engine::getSettleFaultCount)
                .counter("core_exhausted_holds_reaped_total", "Fully drawn holds reaped from accounts",
                        engine::getExhaustedHoldsReaped)
                .counter("core_drain_timer_fires_total",
                        "Egress drain backstop fires (armed only while an egress queue holds frames after a drain;"
                                + " still on an idle leader)",
                        () -> drainTimerFires)
                .counter("core_liveness_timer_fires_total",
                        "Liveness tick fires, every 500 ms of cluster time while there is a leader (a chain that stops"
                                + " advancing is match#25)",
                        () -> livenessTimerFires)
                .counter("core_resumable_sessions_closed_total",
                        "Sessions closed at their egress queue ceiling instead of blocking the engine (every core session is resumable)",
                        () -> resumableSessionsClosed)
                .counter("core_egress_total_limit_closes_total",
                        "Of core_resumable_sessions_closed_total: closed because the queues of all sessions together had reached"
                                + " core_egress_held_limit_bytes, or the machine had no memory for them; the session that held most was closed",
                        () -> closedAtTotalLimit)
                .gauge("core_egress_held_bytes", "Memory the egress queues of all sessions hold, off the heap, in whole segments",
                        () -> egressHeldBytes)
                .gauge("core_egress_held_limit_bytes", "The bound of core_egress_held_bytes", egressMemory::totalLimitBytes)
                // Core_sessions{class} is the registered-session family (OrderEngineMetrics); this was its old name
                .gauge("core_egress_sessions", "Client sessions with an egress queue on this node", () -> egressQueues.length)
                .gauge("core_egress_pending_bytes", "Bytes queued for egress across sessions (-1 before the first update on this node)",
                        () -> egressPendingBytesSeen)
                .gauge("core_egress_peak_pending_bytes", "Peak of core_egress_pending_bytes (-1 before the first update on this node)",
                        () -> egressPeakPendingBytesSeen)
                .counter("core_egress_back_pressured_total",
                        "Egress offers that hit back pressure (-1 before the first update on this node)",
                        () -> egressBackPressuredSeen)
                .gauge("core_application_callback_failed",
                        "1 once a cluster callback threw on this node (apply latched, /ready 503, process stopped), else 0",
                        () -> applicationCallbackFailed ? 1 : 0)
                .counter("core_aeron_errors_total",
                        "Aeron error handler invocations, without what clients sent and the member refused or could"
                                + " not read", AeronCluster.AERON_ERROR_COUNT::get)
                .gauge("core_aeron_error_loop",
                        "1 while one kind of Aeron error keeps coming back on this member (the log names it), else 0",
                        () -> AeronCluster.ERROR_LOOP.active() ? 1 : 0)
                .counter("core_archive_refused_requests_total",
                        "Requests this member's archive refused and reported: not authorised, on another connection's"
                                + " session, or on no session; and the control sessions it ended",
                        () -> AeronCluster.CLIENT_INPUT_ERRORS.count(ClientInputErrors.Kind.REFUSED_REQUEST))
                .counter("core_malformed_client_frames_total",
                        "Frames of remote clients this member could not read (archive control, cluster ingress,"
                                + " consensus), and connect requests with an invalid response channel",
                        () -> AeronCluster.CLIENT_INPUT_ERRORS.count(ClientInputErrors.Kind.MALFORMED_FRAME))
                .counter("core_driver_refused_channels_total",
                        "Channels this member's media driver refused and streams a receiver refused (embedded driver)",
                        () -> AeronCluster.CLIENT_INPUT_ERRORS.count(ClientInputErrors.Kind.REFUSED_CHANNEL))
                .counter("core_ingress_schema_rejects_total",
                        "Ingress frames dropped for a schemaId/version outside this build's supported set (before any body decode)",
                        demuxer::schemaRejectCount)
                .counter("core_ingress_above_ceiling_drops_total",
                        "Ingress frames dropped because their header version is above the recorded wire ceiling (before any body decode)",
                        demuxer::aboveCeilingDropCount)
                .gauge("core_member_compat_generation", "The member version generation this build runs (a jar constant)",
                        () -> memberCompat.generation())
                .gauge("core_member_compat_level", "The member version level this build runs (a jar constant)",
                        () -> memberCompat.level())
                .gauge("core_supported_behavior_versions",
                        "Behaviour versions this jar runs, as a bitmask (bit v-1 for version v; a jar constant)",
                        () -> com.openexchange.cluster.MemberCompat.behaviorBitmask(CoreMemberCompat.behaviors()))
                .gauge("core_followed_match_behaviors",
                        "Match engine behaviour versions this jar follows, as a bitmask (bit v-1 for version v; a jar constant)",
                        engine::followedMatchBehaviours)
                .gauge("core_supported_min_wire_version", "The lowest money-schema version this jar accepts (a jar constant)",
                        () -> CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION)
                .gauge("core_supported_max_wire_version", "The highest money-schema version this jar accepts (a jar constant)",
                        demuxer::maxSupportedVersion)
                .gauge("core_max_wire_version", "The recorded wire ceiling (replicated state), 0 while no CoreConfig is recorded",
                        engine::recordedMaxWireVersion)
                .counter("core_ingress_decode_rejects_total",
                        "Ingress frames dropped for frame/group bounds or an invalid enum/field byte (poison input, expected)",
                        demuxer::decodeRejectCount)
                .counter("core_ingress_apply_errors_total",
                        "Application faults after a decoded command entered the engine; nonzero fences this node until restart",
                        demuxer::applyErrorCount)
                .counter("core_ingress_unknown_template_total",
                        "Ingress frames whose templateId money-schema does not define", demuxer::unknownTemplateCount)
                .counter("core_ingress_unhandled_template_total",
                        "Ingress frames whose v6 templateId this build does not serve yet (gateway ahead of the core)",
                        demuxer::unhandledTemplateCount)
                .counter("core_ingress_unconfigured_refusals_total",
                        "Money and order commands refused because no CoreConfig is recorded yet (before the genesis)",
                        demuxer::unconfiguredRefusedCount)
                .counter("core_engine_unconfigured_refusals_total",
                        "Engine entry points refused because no CoreConfig is recorded yet (the belt behind the ingress refusal; should stay 0)",
                        engine::unconfiguredRefusedCount)
                .counter("core_config_adopt_non_virgin_refusals_total",
                        "Genesis CoreConfig ADOPTs refused because the ledger was not virgin; MUST be alerted on",
                        engine::adoptOnNonVirginRefusedCount)
                .counter("core_settle_rejects_total",
                        "Feed settles refused before any mutation (unknown market, bad amounts, overflow); MUST be alerted on",
                        engine::getSettleRejectCount)
                .counter("core_egress_oversize_drops_total",
                        "Egress frames larger than a session publication's max message length, lost for that session; should stay 0",
                        this::egressOversizeDrops)
                .counter("core_ingress_unauthorised_total",
                        "Ingress commands refused for session authority (class, user scope, registration); never a fence",
                        demuxer::unauthorisedCount)
                .counter("core_backup_queries_denied_total",
                        "BackupQuery requests denied by the class table on this node: only REPLICA may query",
                        () -> { final var z = sessionAuthorisation; return z == null ? 0L
                                : z.deniedCount(com.openexchange.cluster.auth.ClassAuthorisationService.BACKUP_QUERY); })
                .gauge("core_standby_interval_minutes",
                        "SNAPSHOT_STANDBY_INTERVAL_MINUTES of this node's cadence (0 = no standby schedule)",
                        () -> java.util.concurrent.TimeUnit.NANOSECONDS.toMinutes(snapshotCadence.standbyIntervalNs()))
                .counter("core_standby_requests_total",
                        "STANDBY_SNAPSHOT toggles this node made while leading (flags-1 actions; no member snapshots)",
                        snapshotCadence::standbyRequestCount)
                .counter("core_standby_toggle_deferred_total",
                        "Due standby requests that found the toggle held (a SNAPSHOT or an operator); retried next evaluation",
                        snapshotCadence::standbyDeferredCount)
                .counter("core_standby_toggle_lost_total",
                        "Standby requests that can never be appended (INACTIVE toggle, stale, or leadership lost)",
                        snapshotCadence::standbyLostCount)
                .counter("core_standby_toggle_ambiguous_total",
                        "Standby requests completed while another action was toggled in the same evaluation",
                        snapshotCadence::standbyAmbiguousCount)
                .gauge("core_sessions_known", "Sessions in the replicated authority table", () -> engine.sessions().size())
                .gauge("core_order_entry_gate",
                        "1 when the global order-entry gate is OPEN, else 0 (reason in the log and AdmissionState)",
                        () -> engine.gate().state(com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL)
                                == com.openexchange.core.domain.GateState.OPEN ? 1 : 0)
                .counter("core_sweep_timer_fires_total",
                        "Deadline sweep timer fires applied on this node (one log entry each; K3-D)", () -> sweepTimerFires)
                .gauge("core_deadline_index_size", "Entries in the derived deadline index (GTD, replace, requestId TTL)",
                        () -> engine.deadlines().size())
                .gauge("core_last_log_time_ms", "Monotone log time last applied by this ledger (cluster time in epoch"
                        + " ms, floored from the bound unit; 0 before the bind)", () -> {
                            final com.openexchange.cluster.time.ClusterTime time = applier.clusterTime();
                            return time == null ? 0L : time.toMillis(engine.getLastLogTime());
                        })
                .include(com.openexchange.core.infrastructure.metrics.OrderEngineMetrics.of(engine.metricsView(), this::egressDiscardCloses))
                .counter("core_refused_session_close_failures_total", "Refused sessions left open: the consensus module"
                        + " did not take the close request", () -> refusedCloseFailuresTotal)
                .include(this::snapshotModeMetrics)
                .text(this::archiveBootMetrics)
                .text(this::droppedEntriesMetrics)
                .text(this::logRecordingMetrics)
                .text(this::journalRecordingMetrics);
    }

    /** The stub-mode, restore, skip-window, tail and floor counters (plain longs). */
    private void snapshotModeMetrics(final com.openexchange.core.infrastructure.metrics.CoreMetricsBody body) {
        body.gauge("core_snapshot_mode", "SNAPSHOT_MODE of this node: 0 off, 1 shadow (node-local; never reaches the engine)",
                () -> snapshotMode == SnapshotMode.SHADOW ? 1 : 0);
        for (final SnapshotModeCounters.C c : SnapshotModeCounters.C.values()) {
            final boolean gauge = c == SnapshotModeCounters.C.RESTORE_PATH || c == SnapshotModeCounters.C.RESTORE_CANDIDATES_SCANNED
                    || c == SnapshotModeCounters.C.TAIL_MS || c == SnapshotModeCounters.C.JOURNAL_TAIL_SEQ
                    || c == SnapshotModeCounters.C.JOURNAL_TAIL_READ_MS || c == SnapshotModeCounters.C.RESTORE_UNPROVEN;
            final java.util.function.LongSupplier v = () -> snapshotModeCounters.get(c);
            if (gauge) {
                body.gauge(c.metricName("core"), "Snapshot mode and shadow restore: " + c.metricName("core"), v);
            } else {
                body.counter(c.metricName("core"), "Snapshot mode and shadow restore: " + c.metricName("core"), v);
            }
        }
        final SnapshotModeCounters.Refusal[] refusals = SnapshotModeCounters.Refusal.values();
        final String[] refusalNames = new String[refusals.length];
        final java.util.function.LongSupplier[] refusalValues = new java.util.function.LongSupplier[refusals.length];
        for (int i = 0; i < refusals.length; i++) {
            final SnapshotModeCounters.Refusal r = refusals[i];
            refusalNames[i] = r.name();
            refusalValues[i] = () -> snapshotModeCounters.refused(r);
        }
        body.labelledGauge("core_restore_candidates_refused_total", "Restore candidates refused before the engine, by"
                + " reason (cumulative)", "reason", refusalNames, refusalValues);
        final SnapshotModeCounters.ConflictAt[] at = SnapshotModeCounters.ConflictAt.values();
        final String[] atNames = new String[at.length];
        final java.util.function.LongSupplier[] atValues = new java.util.function.LongSupplier[at.length];
        for (int i = 0; i < at.length; i++) {
            final SnapshotModeCounters.ConflictAt a = at[i];
            atNames[i] = a.name();
            atValues[i] = () -> snapshotModeCounters.conflicts(a);
        }
        body.labelledGauge("core_restore_conflict_total", "Shadow CONFLICTs met by a restore rule (cumulative; CRITICAL)",
                "path", atNames, atValues);
        final com.openexchange.cluster.log.FrameKind[] kinds = SnapshotModeCounters.DROPPABLE;
        final String[] kindNames = new String[kinds.length];
        final java.util.function.LongSupplier[] kindValues = new java.util.function.LongSupplier[kinds.length];
        for (int i = 0; i < kinds.length; i++) {
            final com.openexchange.cluster.log.FrameKind k = kinds[i];
            kindNames[i] = k.name();
            kindValues[i] = () -> snapshotModeCounters.dropped(k);
        }
        body.labelledGauge("core_skip_dropped_total", "Frames a SKIP window kept from the applier, by kind (cumulative)",
                "kind", kindNames, kindValues);
        for (final com.openexchange.cluster.shadow.ShadowHousekeeping.Counter c
                : com.openexchange.cluster.shadow.ShadowHousekeeping.Counter.values()) {
            body.gauge(c.metricName(), "Shadow floor/retention/housekeeping (-1 while the floor is not wired)",
                    () -> {
                        final MemberShadowHousekeeping hk = shadowHousekeeping;
                        return hk == null ? -1 : hk.counters().get(c);
                    });
        }
        final com.openexchange.cluster.shadow.ShadowEntry.State[] states =
                com.openexchange.cluster.shadow.ShadowEntry.State.values();
        final String[] stateNames = new String[states.length];
        final java.util.function.LongSupplier[] stateValues = new java.util.function.LongSupplier[states.length];
        for (int i = 0; i < states.length; i++) {
            final com.openexchange.cluster.shadow.ShadowEntry.State st = states[i];
            stateNames[i] = st.name();
            stateValues[i] = () -> {
                final MemberShadowHousekeeping hk = shadowHousekeeping;
                return hk == null ? 0 : hk.counters().skippedNonUsable(st);
            };
        }
        body.labelledGauge("shadow_retention_skipped_non_usable", "Shadow copies retention never purges, by state"
                + " (cumulative over passes)", "state", stateNames, stateValues);
        for (final com.openexchange.cluster.OffBoxWatermark.Gauge g
                : com.openexchange.cluster.OffBoxWatermark.Gauge.values()) {
            body.gauge("core_" + g.metricName(), g.help(), () -> {
                final com.openexchange.cluster.SnapshotLogPruner p = logPruner;
                return g.read(p == null ? null : p.offBoxWatermark());
            });
        }
        // core_journal_retention_*{journal} and the per-reader series: rendered by the kit agent, whose reader label
        // values are the files registered on this member
        body.text(() -> {
            final com.openexchange.cluster.journal.JournalRetentionAgent retention = journalRetention;
            if (retention != null) {
                return retention.renderMetrics("core");
            }
            return journalRetentionStartFailure == null ? ""
                    : com.openexchange.cluster.journal.JournalRetentionAgent.renderNotStarted("core");
        });
        // core_consensus_module_*, core_service_*, core_snapshot_total_*, core_snapshot_service_*, core_driver_* and
        // core_archive_*: rendered by the kit from the values its own thread sampled (the scrape reads no counter)
        body.text(() -> {
            final com.openexchange.cluster.StallMetrics stall = stallMetrics;
            return stall == null ? "" : stall.renderMetrics();
        });
        body.counter("core_journal_tail_budget_bytes_total", "Bytes the journal tail readers asked the archive to"
                + " replay under JOURNAL_TAIL_READ_BUDGET_BYTES", tailReadBudget::grantedBytesTotal);
        body.counter("core_journal_tail_budget_wait_ms_total", "Time the journal tail readers waited for room in"
                + " JOURNAL_TAIL_READ_BUDGET_BYTES", tailReadBudget::waitedMsTotal);
        body.counter("pruner_wakes_by_shadow_total", "Purge passes run because a shadow requested one", () -> {
            final com.openexchange.cluster.SnapshotLogPruner p = logPruner;
            return p == null ? 0 : p.wakesByShadow();
        });
        for (final com.openexchange.cluster.shadow.ShadowCounters.Counter c
                : com.openexchange.cluster.shadow.ShadowCounters.Counter.values()) {
            body.gauge(c.metricName(), "Shadow catalog/loader counter on this node", () -> shadowCounters.get(c));
        }
        pullMetrics(body);
        producerMetrics(body);
    }

    /** The follower producer's series, the kit writer's labelled ones and the floor-side witness gauge. */
    private void producerMetrics(final com.openexchange.core.infrastructure.metrics.CoreMetricsBody body) {
        shadowProducer.metrics(body);
        final com.openexchange.cluster.shadow.ShadowKind[] kinds = com.openexchange.cluster.shadow.ShadowKind.values();
        final String[] kindNames = new String[kinds.length];
        final java.util.function.LongSupplier[] kindValues = new java.util.function.LongSupplier[kinds.length];
        for (int i = 0; i < kinds.length; i++) {
            final com.openexchange.cluster.shadow.ShadowKind k = kinds[i];
            kindNames[i] = k.name();
            kindValues[i] = () -> shadowCounters.writeTotal(k);
        }
        body.labelledGauge("shadow_write_total", "Shadows this node's writer wrote, by kind (cumulative)", "kind",
                kindNames, kindValues);
        final com.openexchange.cluster.shadow.ShadowWriter.Reason[] reasons =
                com.openexchange.cluster.shadow.ShadowWriter.Reason.values();
        final String[] reasonNames = new String[reasons.length];
        final java.util.function.LongSupplier[] reasonValues = new java.util.function.LongSupplier[reasons.length];
        for (int i = 0; i < reasons.length; i++) {
            final com.openexchange.cluster.shadow.ShadowWriter.Reason r = reasons[i];
            reasonNames[i] = r.name();
            reasonValues[i] = () -> shadowCounters.writeFailed(r);
        }
        body.labelledGauge("shadow_write_failed_total", "Shadow writes this node's writer refused or failed, by reason"
                + " (cumulative)", "reason", reasonNames, reasonValues);
        final com.openexchange.cluster.shadow.ProducerKind[] pk = com.openexchange.cluster.shadow.ProducerKind.values();
        final String[] pkNames = new String[pk.length];
        final java.util.function.LongSupplier[] pkValues = new java.util.function.LongSupplier[pk.length];
        for (int i = 0; i < pk.length; i++) {
            final com.openexchange.cluster.shadow.ProducerKind k = pk[i];
            pkNames[i] = String.valueOf(k.letter());
            pkValues[i] = () -> {
                final MemberShadowHousekeeping hk = shadowHousekeeping;
                return hk == null ? 0 : hk.witnessMissing(k);
            };
        }
        body.labelledGauge("shadow_floor_witness_missing", "1 while the newest ALIGNED position has had fewer than two"
                + " producers for longer than SHADOW_WITNESS_ALARM_MS and this kind is missing", "kind", pkNames,
                pkValues);
    }

    /** The refusal reasons {@code shadow_pull_refused_total} is exported with (the puller's classes). */
    static String[] pullRefusalReasons() {
        final java.util.List<String> out = new java.util.ArrayList<>(java.util.List.of("GENERIC", "MAX_RECORDINGS",
                "REPLICATION_CONNECTION_FAILURE", "STORAGE_SPACE", "INCOMPLETE", "TIMEOUT", "CORRUPT"));
        for (final com.openexchange.cluster.shadow.ShadowEntry.State st
                : com.openexchange.cluster.shadow.ShadowEntry.State.values()) {
            if (!out.contains(st.name())) {
                out.add(st.name());
            }
        }
        return out.toArray(new String[0]);
    }

    /**
     * The puller counters: the running puller's plus the startup pull's (3b). {@code shadow_pull_inflight} and
     * {@code shadow_pull_purge_pending} are the running puller's only; every series is 0 while no puller ran.
     */
    long pullCounter(final com.openexchange.cluster.shadow.ShadowPuller.Counter c) {
        final MemberShadowHousekeeping hk = shadowHousekeeping;
        final com.openexchange.cluster.shadow.ShadowPuller running = hk == null ? null : hk.puller();
        final com.openexchange.cluster.shadow.ShadowPuller startup = startupPuller;
        final boolean gauge = c == com.openexchange.cluster.shadow.ShadowPuller.Counter.INFLIGHT
                || c == com.openexchange.cluster.shadow.ShadowPuller.Counter.PURGE_PENDING;
        return (running == null ? 0 : running.counters().get(c))
                + (startup == null || gauge ? 0 : startup.counters().get(c));
    }

    /** {@code shadow_pull_refused_total{reason}}, running and startup pullers together. */
    long pullRefused(final String reason) {
        final MemberShadowHousekeeping hk = shadowHousekeeping;
        final com.openexchange.cluster.shadow.ShadowPuller running = hk == null ? null : hk.puller();
        final com.openexchange.cluster.shadow.ShadowPuller startup = startupPuller;
        return (running == null ? 0 : running.counters().refused(reason))
                + (startup == null ? 0 : startup.counters().refused(reason));
    }

    private void pullMetrics(final com.openexchange.core.infrastructure.metrics.CoreMetricsBody body) {
        for (final com.openexchange.cluster.shadow.ShadowPuller.Counter c
                : com.openexchange.cluster.shadow.ShadowPuller.Counter.values()) {
            final boolean gauge = c == com.openexchange.cluster.shadow.ShadowPuller.Counter.INFLIGHT
                    || c == com.openexchange.cluster.shadow.ShadowPuller.Counter.PURGE_PENDING;
            if (gauge) {
                body.gauge(c.metricName(), "Shadow puller: " + c.metricName(), () -> pullCounter(c));
            } else {
                body.counter(c.metricName(), "Shadow puller: " + c.metricName(), () -> pullCounter(c));
            }
        }
        final String[] reasons = pullRefusalReasons();
        final java.util.function.LongSupplier[] values = new java.util.function.LongSupplier[reasons.length];
        for (int i = 0; i < reasons.length; i++) {
            final String r = reasons[i];
            values[i] = () -> pullRefused(r);
        }
        body.labelledGauge("shadow_pull_refused_total", "Shadow pulls refused, by class (cumulative; archive,"
                + " INCOMPLETE and TIMEOUT are retried, content refusals never)", "reason", reasons, values);
        body.gauge("shadow_anchor_rule_two_producers", "1 when SHADOW_ANCHOR_RULE=two-producers, 0 for any-verified",
                () -> snapshotModeSettings.anchorRule()
                        == com.openexchange.cluster.shadow.ShadowFloor.AnchorRule.TWO_PRODUCERS ? 1 : 0);
    }

    /**
     * Arm the snapshot rhythm and the log pruner.
     *
     * <p>Same wiring as the matching engine, deliberately: the code is one copy
     * in cluster-kit and both engines call it the same way. A feature added to
     * one engine's durability and not the other is how the core ended up with no
     * snapshot trigger at all.</p>
     *
     * <p>The cadence starts from {@code cluster.logPosition()}, which here is the
     * recovery position - the last snapshot's position on a node that recovered
     * from one, 0 at genesis. Starting from 0 on a recovered node would make it
     * believe the whole log accumulated since its last snapshot.</p>
     */
    private void startDurability(final Cluster cluster) {
        try {
            final int clusterId = cluster.context().clusterId();
            snapshotCadence.bind(
                    () -> com.openexchange.cluster.SnapshotCadence.findControlToggle(
                            cluster.aeron(), clusterId),
                    cluster.logPosition(), System.nanoTime());

            if (com.openexchange.cluster.SnapshotCadence.booleanFromEnv(
                    "SNAPSHOT_PRUNE_ENABLED", "snapshot.prune.enabled", true)) {
                // The retention floor (same as the matching engine): the purge never passes a position another
                // member may still need (RETENTION_FLOOR, default apply; report only logs it). A follower reads the
                // leader's log start through the reader ClusterConfig built with this member's REPLICA credential.
                logPruner = requirePeerArchiveReaders().retentionFloor(
                        new com.openexchange.cluster.SnapshotLogPruner(
                                cluster.context().clusterDir(),
                                cluster.context().archiveContext().clone(),
                                clusterId,
                                readiness::ready),
                        com.openexchange.cluster.ClusterMemberPositions.from(cluster.aeron(), cluster.context()),
                        () -> isLeader)
                        // The off-box bound, in both snapshot modes: one more minimum on top of this member's own
                        // floor and the retention floor (RETENTION_OFFBOX, default off: no bound). It is a separate
                        // input of the pruner, so the ShadowFloor stays the pruner's watermark below.
                        .offBoxWatermark(offBoxWatermark(cluster.context().clusterDir(), clusterId));
                if (snapshotModeSettings.floorEnabled()) {
                    // 9.1-9.3: the floor is wired in BOTH modes. Its precondition reads the
                    // newest group's payload kind: a FULL image answers P_cm (today's pruning, unchanged); a stub
                    // (shadow mode, the skip-window snapshot of an off node, or a mode switch) is purged only
                    // behind a restorable local shadow. The housekeeping runs on the pruner thread.
                    shadowHousekeeping = requirePeerArchiveReaders().shadowHousekeeping(cluster.context().clusterDir(),
                            cluster.context().archiveContext().clone(), clusterId, snapshotModeSettings, snapshotModeCounters,
                            shadowCounters, shadowVerdicts,
                            new com.openexchange.cluster.shadow.ShadowHousekeeping.Counters(),
                            () -> publishedGenesisId, cluster.context().errorHandler(), pullSettings(), pullHost(),
                            this::leaderNow, "shadow-puller-core-" + cluster.memberId())
                            .leaderArchiveEndpoint(shadowProducer::leaderArchiveEndpoint)
                            .tailReadBudget(tailReadBudget)
                            .journalWriter(moneyJournal == null
                                    ? com.openexchange.cluster.journal.WriterRecording.withoutWriter()
                                    : moneyJournal.writerRecording());
                    // the producer's slot is the cluster member id (cluster.memberId() is still -1 in onStart: the
                    // consensus context names it); the witness alarm is wired with it, whether or not this node produces
                    final io.aeron.cluster.ConsensusModule.Context cctx = consensusContext;
                    if (cctx != null && cctx.clusterMembers() != null) {
                        final java.util.Map<String, Integer> memberOfArchive = new java.util.HashMap<>();
                        for (final io.aeron.cluster.ClusterMember cm
                                : io.aeron.cluster.ClusterMember.parse(cctx.clusterMembers())) {
                            memberOfArchive.put(cm.archiveEndpoint(), cm.id());
                        }
                        shadowHousekeeping.members(cctx.clusterMemberId(), memberOfArchive);
                    }
                    if (snapshotMode == SnapshotMode.SHADOW && cctx != null && cctx.clusterMembers() != null) {
                        final int members = io.aeron.cluster.ClusterMember.parse(cctx.clusterMembers()).length;
                        // the attestation every member publishes, and the floor a leader purges behind while it
                        // holds no shadow of its own (it never pulls): SHADOW_LEADER_REMOTE_FLOOR
                        shadowHousekeeping.leaderRemoteFloor(cctx.clusterMemberId());
                        shadowHousekeeping.producer(new MemberShadowHousekeeping.ProducerWiring(cctx.clusterMemberId(),
                                members,
                                shadowProducer::onWriteResult, shadowFaults.writerFactory, shadowFaults.sweepOff,
                                shadowFaults.witnessAlarmOff));
                    }
                    final com.openexchange.cluster.shadow.ShadowFloor floor = shadowHousekeeping.floor();
                    logPruner.watermark(prunerWatermarkOverride != null ? prunerWatermarkOverride : floor)
                            .wake(floor::purgeRequested)
                            .onWake(shadowHousekeeping);
                    // the runtime second net of 4.1: a pruner that purges behind anything else is refused
                    if (!logPruner.watermarkIs(floor)) {
                        logPruner = null;
                        failApplicationCallback();
                        System.err.println("FATAL shadow restore: pruner watermark is not the ShadowFloor (SNAPSHOT_MODE="
                                + snapshotMode.text() + ")");
                        failFast.run();
                        return;
                    }
                    System.out.println("[PRUNE] SNAPSHOT_MODE=" + snapshotMode.text() + ": purge bounded by the ShadowFloor"
                            + " (full newest group: P_cm; stub: margin=" + snapshotModeSettings.floorMargin().text()
                            + "), woken by new VERIFIED shadows");
                } else if (snapshotMode == SnapshotMode.SHADOW) {
                    System.err.println("[PRUNE] CRITICAL: SNAPSHOT_MODE=shadow with SHADOW_FLOOR_ENABLED=false (test-only "
                            + "override): this node purges below its stub with no shadow floor");
                } else {
                    System.err.println("[PRUNE] CRITICAL: SHADOW_FLOOR_ENABLED=false (test-only override): this node"
                            + " purges to its newest snapshot even when that snapshot is a stub");
                }
                logPruner.start();
            } else {
                logPrunerStartFailure = com.openexchange.cluster.SnapshotLogPruner.DISABLED;
                System.out.println("[PRUNE] disabled by SNAPSHOT_PRUNE_ENABLED=false — "
                        + "this node's cluster log will grow until something else purges it");
            }
        } catch (Exception e) {
            // Loud, and NOT fatal: a node that cannot arm its own durability must
            // still serve the ledger. But this failure is easy to
            // miss, so it is reported as what it is, on /health too.
            logPrunerStartFailure = "did not start: " + e;
            System.err.println("CORE CRITICAL: snapshot cadence/log pruner did not start: "
                    + "this cluster will not snapshot or reclaim disk on its own: " + e);
            e.printStackTrace();
        }
    }

    /** This member's off-box watermark: engine core, its cluster id, and the genesis id the service thread publishes. */
    private com.openexchange.cluster.OffBoxWatermark offBoxWatermark(final java.io.File clusterDir, final int clusterId) {
        final java.util.function.LongSupplier genesis = () -> publishedGenesisId;
        return offBoxOverride == null
                ? new com.openexchange.cluster.OffBoxWatermark(clusterDir,
                        com.openexchange.cluster.OffBoxWatermark.ENGINE_CORE, clusterId, genesis)
                : new com.openexchange.cluster.OffBoxWatermark(clusterDir,
                        com.openexchange.cluster.OffBoxWatermark.ENGINE_CORE, clusterId, genesis, offBoxOverride.mode(),
                        offBoxOverride.alarmBytes(), offBoxOverride.staleMs(), offBoxOverride.maxHoldBytes());
    }

    /**
     * Start the journal retention thread: the kit's one purge owner for this member's money journal (stream 4101) and
     * order journal (stream 4102) recordings, on its own thread with its own archive session. It runs whatever
     * {@code SNAPSHOT_PRUNE_ENABLED} says, and with both journals' modes {@code off} (the default) it only lists the
     * recordings so the bytes they hold are exported. The settings were checked at boot ({@code AeronCluster});
     * the off-box bound is the member's {@code RETENTION_OFFBOX} mode, its watermark file and the limit of the hold,
     * as the log pruner reads them.
     */
    private void startJournalRetention(final Cluster cluster) {
        try {
            final int clusterId = cluster.context().clusterId();
            final com.openexchange.cluster.OffBoxWatermark.Mode offBoxMode = offBoxOverride != null
                    ? offBoxOverride.mode() : com.openexchange.cluster.OffBoxWatermark.modeSetting();
            final long offBoxMaxHold = offBoxOverride != null ? offBoxOverride.maxHoldBytes()
                    : com.openexchange.cluster.OffBoxWatermark.maxHoldBytesSetting(offBoxMode);
            final com.openexchange.cluster.journal.JournalRetentionAgent agent =
                    new com.openexchange.cluster.journal.JournalRetentionAgent(cluster.context().clusterDir(),
                            cluster.context().archiveContext().clone(),
                            com.openexchange.cluster.journal.JournalReaders.ENGINE_CORE, clusterId,
                            () -> publishedGenesisId,
                            com.openexchange.core.infrastructure.journal.CoreJournalProfiles.retentionSettings(),
                            com.openexchange.core.infrastructure.journal.CoreJournalProfiles.ALL)
                            .offBox(offBoxMode, offBoxMaxHold);
            agent.start();
            journalRetention = agent;
        } catch (final Throwable t) {
            // loud and not fatal, as for the pruner: a member that cannot arm its retention still serves the ledger.
            // The failure stays visible: core_journal_retention_agent_state 4 on /metrics and a line on /health.
            journalRetentionStartFailure = "did not start: " + t;
            System.err.println("CORE CRITICAL: journal retention did not start: this member will not reclaim the disk"
                    + " of its money and order journal recordings: " + t);
            t.printStackTrace();
        }
    }

    /**
     * Set by the node ({@code AeronCluster}) from its parsed {@code TRANSPORT_DRIVER_MODE} before launch: whether this
     * member runs on an external media driver (a member capability). The service never reads the environment for it;
     * a rig that does not set it runs on its own embedded driver.
     */
    public void externalDriver(final boolean external) {
        this.externalDriver = external;
    }

    /** Set by {@code ClusterConfig.create} before launch: the port the probe endpoint binds. */
    void nodeEndpointPort(final int port) {
        this.nodeEndpointPort = port;
    }

    /** The port the probe endpoint binds (0 when no cluster config set one). */
    int nodeEndpointPort() {
        return nodeEndpointPort;
    }

    /**
     * This member's id, handed by {@code ClusterConfig.create} from the launcher's {@link ClusterMembership} (the
     * cluster's own {@code memberId()} is still -1 early in onStart). The service never reads the environment for it.
     */
    void memberId(final int memberId) {
        nodeMetrics.setMemberId(memberId);
    }

    /** The member id this service reports ({@code core_member_id}); -1 until a cluster config hands one. */
    int memberId() {
        return nodeMetrics.memberId();
    }

    /**
     * The probe endpoint, on the port {@code ClusterConfig.create} computed from the port base, the member id and the
     * stride (the same port on every host at the default stride), because the member id is still -1 this early (see
     * {@code allocateEgressCounters}) and a probe on the wrong port reads as a dead node.
     */
    private void startNodeEndpoint() {
        try {
            // The member id came with the port from ClusterConfig.create (memberId(int)). The port ClusterConfig.create
            // computed and checked (base + node x stride + the kit's endpoint offset).
            final int port = nodeEndpointPort;
            if (port <= 0) {
                System.err.println("NODE CRITICAL: no probe port was set (ClusterConfig.create sets it); the probe"
                        + " endpoint is not started and this node reads as dead");
                return;
            }
            // /health and /ready end with version= and build= from this engine jar's manifest (telemetry only)
            // then the capability tokens: what this build can do and what the cluster recorded (S4 R-B1)
            final com.openexchange.cluster.BuildInfo build =
                    com.openexchange.cluster.BuildInfo.of(CoreClusteredService.class);
            stateCheck = new StateCheck(cluster.context().clusterDir(), () -> publishedGenesisId, build);
            shadowProducer.stateCheck(stateCheck);
            if (droppedEntries != null) {
                stateCheck.droppedEntries(droppedEntries.guard());
            }
            nodeEndpoint = new com.openexchange.cluster.NodeEndpoint(this::probe, metricsBody()::render)
                    .withBuild(build)
                    .capabilities(capabilities)
                    .jsonRoute(StateCheck.ROUTE, stateCheck);
            nodeEndpoint.start(port);
        } catch (Exception e) {
            // A probe endpoint must never be the reason the ledger does not start.
            System.err.println("NODE: failed to start probe endpoint: " + e.getMessage());
        }
    }

    /** The hold or the seal as this member applied it, for the probe: one immutable text, written by the apply thread. */
    private volatile String exchangeText = "exchange=unknown";
    private com.openexchange.core.domain.ExchangeState shownState;
    private long shownMoneySeq;
    private int shownMissing;
    private int shownBehind;

    /** Why new deposits wait, for the probe; empty while they do not. Written by the apply thread. */
    private volatile String depositsText = "";
    private com.openexchange.core.domain.RejectReason shownWait;
    private long shownWaitTerm = -1L;
    private long waitSinceUs;

    private void showDeposits() {
        final com.openexchange.core.domain.StartCheckView check = engine.startCheckView();
        final com.openexchange.core.domain.RejectReason wait = check.depositWait();
        final int open = check.openChecks();
        final long term = wait == null || open == 0 ? -1L : check.checkTerm(open - 1);
        if (wait == shownWait && term == shownWaitTerm) {
            return;
        }
        final long nowUs = applier.clusterTime().toMicros(engine.getLastLogTime());
        if (shownWait == null) {
            waitSinceUs = open == 0 ? nowUs : check.checkTimeUs(0);
        }
        shownWait = wait;
        shownWaitTerm = term;
        final String why = wait == null ? null : wait == com.openexchange.core.domain.RejectReason.CORE_BEHIND
                ? "CORE_BEHIND, the money database is ahead of this core"
                : "START_CHECK of term " + term + ", nobody has answered for the money database";
        depositsText = why == null ? "" : " deposits wait: " + why;
        if (liveLog()) {
            if (why == null) {
                System.out.println("[DEPOSITS] taken again: they waited " + com.openexchange.cluster.time.ClusterTime.of(
                        java.util.concurrent.TimeUnit.MICROSECONDS).toMillis(nowUs - waitSinceUs) + " ms of log time");
            } else {
                System.out.println("[DEPOSITS] deposits wait: " + why
                        + " | each is refused, nothing is booked, and its sender sends it again");
            }
        }
    }

    /**
     * After every applied entry and after a restore. An open exchange has one text, so this costs a compare there. A core
     * that is behind takes no order and is not called open; /health and /ready still answer 200 for it, because
     * customers can cancel. A hold or a seal keeps its own word and names the cause at its end.
     */
    private void showExchange() {
        showDeposits();
        final com.openexchange.core.domain.ExchangeHoldView v = engine.holdView();
        final com.openexchange.core.domain.ExchangeState state = v.state();
        final int behind = engine.startCheckView().behindCause().code(); // the number of core_behind_cause
        if (state == com.openexchange.core.domain.ExchangeState.OPEN) {
            if (shownState != state || shownBehind != behind) {
                shownState = state;
                shownBehind = behind;
                exchangeText = behind == 0 ? "exchange=open" : "exchange=core-behind cause=" + behind;
            }
            return;
        }
        final long moneySeq = v.moneySeq();
        final int missing = v.missing();
        if (shownState == state && shownBehind == behind && shownMoneySeq == moneySeq && shownMissing == missing) {
            return;
        }
        shownState = state;
        shownBehind = behind;
        shownMoneySeq = moneySeq;
        shownMissing = missing;
        final boolean sealed = state == com.openexchange.core.domain.ExchangeState.SEALED;
        exchangeText = (sealed ? "exchange=sealed restore=" + v.restoreId() + " successor=" + v.successorBranch()
                : "exchange=held restore=" + v.restoreId())
                + " heldAt=" + v.heldLogPosition()
                + (sealed ? " sealedAt=" + v.sealedLogPosition() : "")
                + " moneySeq=" + moneySeq + " missing=" + (sealed ? v.acceptedMissing() : missing)
                + (behind == 0 ? "" : " coreBehind=" + behind);
    }

    /**
     * The probe the endpoint serves: the kit's readiness, closed while the order journal's ring alarm holds (a member
     * whose archive stopped taking the journal must not read ready), and the journal's settings and hole ranges in the
     * detail line on every answer.
     */
    com.openexchange.cluster.NodeReadiness.Probe probe() {
        final com.openexchange.cluster.NodeReadiness.Probe current =
                withErrorLoop(
                        withMissingMatchEntries(withArchiveLoss(withLogPruner(withJournalRetention(readiness.probe())))));
        final var config = recordedConfig;
        final String risk = config == null ? "none" : config.riskDigest();
        final var base = new com.openexchange.cluster.NodeReadiness.Probe(current.live(), current.ready(),
                current.detail() + " riskSha256=" + risk + " " + exchangeText + depositsText);
        final com.openexchange.core.infrastructure.journal.OrderJournal j = orderJournal;
        if (j == null) {
            return base;
        }
        final boolean stalled = j.alarmed(System.nanoTime());
        final String journal = " order-journal: holes=" + j.holeRanges() + " recordedSeq=" + j.recordedSeq()
                + " ringUsedBytes=" + j.ringUsedBytes() + " settings: " + orderJournalSettings;
        if (stalled) {
            return new com.openexchange.cluster.NodeReadiness.Probe(base.live(), false,
                    "order-journal-stalled (ring above the alarm bound) " + base.detail() + journal);
        }
        return new com.openexchange.cluster.NodeReadiness.Probe(base.live(), base.ready(), base.detail() + journal);
    }

    /**
     * The journal retention's hold in the detail line: a journal in mode {@code readers} that is held (no reader, a
     * bad reader file, an unreadable tail), or a pass that fails. Live and ready are unchanged: a member that keeps
     * its journal serves.
     */
    private com.openexchange.cluster.NodeReadiness.Probe withArchiveLoss(
            final com.openexchange.cluster.NodeReadiness.Probe base) {
        // a pending host-restart loss flag: a degraded marker, never a readiness gate (the member is ready once caught
        // up), read from the flag file on every probe so an acknowledgement clears it without a restart
        final CoreArchiveBoot boot = archiveBoot;
        final String loss = boot == null ? null : boot.healthText();
        return loss == null ? base : new com.openexchange.cluster.NodeReadiness.Probe(base.live(), base.ready(),
                base.detail() + " " + loss);
    }

    /** The match journal entries this core waits for, by number; live and ready are unchanged: the member serves. */
    private com.openexchange.cluster.NodeReadiness.Probe withMissingMatchEntries(
            final com.openexchange.cluster.NodeReadiness.Probe base) {
        final String missing = engine.missingMatchEntries();
        return missing == null ? base : new com.openexchange.cluster.NodeReadiness.Probe(base.live(), base.ready(),
                base.detail() + " match-feed: " + missing + ".");
    }

    /** An error of this member that keeps coming back; live and ready are unchanged. */
    private static com.openexchange.cluster.NodeReadiness.Probe withErrorLoop(
            final com.openexchange.cluster.NodeReadiness.Probe base) {
        final String loop = AeronCluster.ERROR_LOOP.healthText();
        return loop == null ? base : new com.openexchange.cluster.NodeReadiness.Probe(base.live(), base.ready(),
                base.detail() + " " + loop);
    }

    /**
     * What is wrong with the log pruner in the detail line: a thread that ended or no longer wakes, a pass that
     * fails, a hold or a gap of the off-box copy. Live and ready are unchanged: a member that keeps its log serves.
     */
    private com.openexchange.cluster.NodeReadiness.Probe withLogPruner(
            final com.openexchange.cluster.NodeReadiness.Probe base) {
        final com.openexchange.cluster.SnapshotLogPruner pruner = logPruner;
        final String problem = logPrunerStartFailure != null || pruner == null ? logPrunerStartFailure
                : pruner.healthProblem();
        return problem == null ? base : new com.openexchange.cluster.NodeReadiness.Probe(base.live(), base.ready(),
                base.detail() + " log-pruner: " + problem);
    }

    private com.openexchange.cluster.NodeReadiness.Probe withJournalRetention(
            final com.openexchange.cluster.NodeReadiness.Probe base) {
        final com.openexchange.cluster.journal.JournalRetentionAgent retention = journalRetention;
        final String error = retention == null ? journalRetentionStartFailure : retention.lastError();
        return error == null ? base : new com.openexchange.cluster.NodeReadiness.Probe(base.live(), base.ready(),
                base.detail() + " journal-retention: " + error);
    }

    /**
     * Replays this member's archive is serving to the configured reader replay stream: the sender-position counters
     * (type 2) of that stream on this member's driver. -1 when no stream is configured or the driver's counters file
     * cannot be read. The scrape maps the file for itself: it may run after the service's Aeron client was closed and
     * unmapped its own view (see {@code egressPendingBytesSeen}).
     */
    long archiveReplaysActive() {
        final com.openexchange.core.infrastructure.journal.OrderJournalSettings settings = orderJournalSettings;
        final Cluster c = cluster;
        if (settings == null || settings.replayProbeStream() == 0 || c == null) {
            return -1L;
        }
        final java.io.File cnc = new java.io.File(c.aeron().context().aeronDirectoryName(),
                io.aeron.CncFileDescriptor.CNC_FILE);
        java.nio.MappedByteBuffer mapping = null;
        try {
            mapping = org.agrona.IoUtil.mapExistingFile(cnc, java.nio.channels.FileChannel.MapMode.READ_ONLY,
                    "driver counters");
            return replaysOnStream(mapping, settings.replayProbeStream());
        } catch (final RuntimeException unreadable) {
            return -1L; // the driver's directory is gone, or this file is not a counters file of this version
        } finally {
            org.agrona.IoUtil.unmap(mapping);
        }
    }

    private static long replaysOnStream(final java.nio.MappedByteBuffer mapping, final int stream) {
        final org.agrona.DirectBuffer meta = io.aeron.CncFileDescriptor.createMetaDataBuffer(mapping);
        io.aeron.CncFileDescriptor.checkVersion(meta.getInt(io.aeron.CncFileDescriptor.cncVersionOffset(0)));
        final long[] n = {0};
        new org.agrona.concurrent.status.CountersReader(
                io.aeron.CncFileDescriptor.createCountersMetaDataBuffer(mapping, meta),
                io.aeron.CncFileDescriptor.createCountersValuesBuffer(mapping, meta),
                java.nio.charset.StandardCharsets.US_ASCII).forEach((counterId, typeId, keyBuffer, label) -> {
                    if (typeId == io.aeron.AeronCounters.DRIVER_SENDER_POSITION_TYPE_ID
                            && keyBuffer.getInt(io.aeron.driver.status.StreamCounter.STREAM_ID_OFFSET) == stream) {
                        n[0]++;
                    }
                });
        return n[0];
    }

    /** How often the error loop hears that this member is ready; the readiness takes a sample no more often. */
    private static final long READY_SAMPLE_NS = com.openexchange.cluster.ConsensusReadiness.SAMPLE_INTERVAL_NS;
    private long readySampledNs;

    /**
     * Called every duty cycle on every member, busy or idle: the only signal
     * that separates a quiet market from a wedged agent thread. Nothing is
     * offered from here, deliberately; see the note on {@code doBackgroundWork}
     * above.
     */
    @Override
    public int doBackgroundWork(final long nowNs) {
        if (applicationCallbackDepth != 0 || applicationCallbackFailed) {
            readiness.tick();
            if (applicationCallbackFailed) {
                readiness.unavailable(namedHaltReason != null ? namedHaltReason : "application-callback-failed");
            }
            return 0; // Never publish a partially applied event as completed.
        }
        if (consensusReadiness == null) {
            readiness.tick();
            readiness.roleChanged(cluster.role());
            readiness.unavailable("consensus-not-configured");
        } else {
            consensusReadiness.poll(cluster, nowNs);
        }
        if (nowNs - readySampledNs >= READY_SAMPLE_NS) {
            readySampledNs = nowNs;
            if (readiness.ready()) {
                AeronCluster.ERROR_LOOP.memberReady();
            }
        }
        if (publishedGenesisId == 0 && (shadowHousekeeping != null || logPruner != null || journalRetention != null)) {
            // ADOPT seen: the floor may arm, and the off-box watermark can be matched to this member
            publishedGenesisId = new CoreShadowIdentity(engine).genesisId();
        }
        if (!consensusModuleInSnapshot()) {
            readyOutsideSnapshot = readiness.ready();
            leaderOutsideSnapshot = consensusReadiness == null ? null : consensusReadiness.leader();
        }
        if (orderJournal != null) {
            // a fresh clock: nowNs is the duty cycle's start, seconds old after a wait on a full ring
            orderJournal.sampleAlarm(System.nanoTime());
        }
        shadowProducer.onBackgroundWork(nowNs, cluster.logPosition(), cluster.memberId());
        if (pendingOutsideCallbackPosition >= 0) {
            // negative control only: the serialize after the action, at depth 0 (the engine may hold later frames)
            final long p = pendingOutsideCallbackPosition;
            pendingOutsideCallbackPosition = -1L;
            shadowProducer.onClusterAction(p, true, false, cluster.memberId(), cluster.time(),
                    applicationCallbackDepth, 0, applier,
                    new CoreShadowIdentity(engine));
        }
        // At most once a second, and only on the leader: is the cluster due a
        // snapshot? Everything past that gate is a long compare.
        return snapshotCadence.tick(nowNs, isLeader, cluster.logPosition());
    }

    /**
     * Allocated on first use, not in {@code onStart}: the member id is still -1 that early, and a
     * counter labelled "member -1" is a counter nobody can attribute in a three-node run.
     */
    private void allocateEgressCounters() {
        if (countersAttempted) {
            return;
        }
        countersAttempted = true;
        try {
            final int memberId = cluster.memberId();
            egressPendingBytes = cluster.aeron().addCounter(
                    EGRESS_COUNTER_TYPE_ID, "core egress pending bytes, member " + memberId);
            egressBackPressured = cluster.aeron().addCounter(
                    EGRESS_COUNTER_TYPE_ID, "core egress back-pressured frames, member " + memberId);
            egressPeakPendingBytes = cluster.aeron().addCounter(
                    EGRESS_COUNTER_TYPE_ID, "core egress peak pending bytes, member " + memberId);
        } catch (final RuntimeException ex) {
            System.err.println("core egress counters unavailable, continuing without them: " + ex);
        }
    }

    private void updateEgressCounters() {
        allocateEgressCounters();
        egressHeldBytes = egressMemory.heldBytes();
        long pending = 0;
        long backPressured = 0;
        long peak = 0;
        for (int i = 0; i < egressQueues.length; i++) {
            final SessionEgressQueue queue = egressQueues[i];
            pending += queue.pendingBytes();
            backPressured += queue.backPressureCount();
            peak = Math.max(peak, queue.peakPendingBytes());
        }
        egressPendingBytesSeen = pending;
        egressBackPressuredSeen = backPressured;
        egressPeakPendingBytesSeen = peak;
        if (egressPendingBytes == null) {
            return;
        }
        egressPendingBytes.setRelease(pending);
        egressBackPressured.setRelease(backPressured);
        egressPeakPendingBytes.setRelease(peak);
    }

    /**
     * Name the consumer that is falling behind. Aggregate counters say egress is the limiter; they do
     * not say <em>whose</em> egress, and the answer decides where the next fix goes (batching versus
     * per-session filtering). The response channel carries the consumer's endpoint, which is the only
     * identifier that means anything from outside. Off the money path, at most one line per second of
     * cluster time (the timer's timestamp against the interval in the bound unit), and silent while
     * every queue is empty.
     */
    private void reportEgressPressure(final long timestamp) {
        if (timestamp - lastEgressReport < egressReportInterval) {
            return;
        }
        if (!egressPending()) {
            return;
        }
        lastEgressReport = timestamp;
        final StringBuilder sb = new StringBuilder(96).append("EGRESS PRESSURE:");
        for (int i = 0; i < egressQueues.length; i++) {
            final SessionEgressQueue queue = egressQueues[i];
            sb.append(" [session=").append(queue.sessionId())
                    .append(" via=").append(queue.session().responseChannel())
                    .append(" pending=").append(queue.pendingBytes())
                    .append("B backPressured=").append(queue.backPressureCount())
                    .append(']');
        }
        System.err.println(sb);
    }

    @Override
    public void onSessionOpen(ClientSession session, long timestamp) {
        beforeEntry();
        applicationCallbackDepth++;
        try {
            applyOnSessionOpen(session, timestamp);
        } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
            haltPrincipalLess(principalLess);
            throw principalLess;
        } catch (final ClusterTimeHalt halted) {
            throw halted;
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
    }

    private void applyOnSessionOpen(ClientSession session, long timestamp) {
        requireClusterTime("session open");
        final long frameEnd = cluster == null ? -1L : cluster.logPosition();
        if (session != null && !skipped(com.openexchange.cluster.log.FrameKind.SESSION_OPEN, frameEnd)) {
            // The principal the authenticator minted rides the SessionOpen log event: every member parses the
            // same bytes into the same authority (K6). Null only in in-process unit tests.
            applier.onSessionOpen(session.id(), rf3(frameEnd), timestamp, session.encodedPrincipal());
        }
        sessionsDirty = true;
        drainEgress();
        armDrainTimerIfNeeded();
        armLivenessTimerIfNeeded();
        armSweepIfNeeded();
    }

    @Override
    public void onSessionClose(ClientSession session, long timestamp, CloseReason closeReason) {
        beforeEntry();
        applicationCallbackDepth++;
        try {
            applyOnSessionClose(session, timestamp, closeReason);
        } catch (final ClusterTimeHalt halted) {
            throw halted;
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
    }

    private void applyOnSessionClose(ClientSession session, long timestamp, CloseReason closeReason) {
        requireClusterTime("session close");
        final long frameEnd = cluster == null ? -1L : cluster.logPosition();
        if (!skipped(com.openexchange.cluster.log.FrameKind.SESSION_CLOSE, frameEnd)) {
            applier.onSessionClose(session.id(), rf3(frameEnd), timestamp, closeReason);
        }
        final SessionEgressQueue left = egressBySessionId.remove(session.id());
        if (left != null) {
            left.reset(); // its memory goes back
        }
        sessionsDirty = true;
        drainEgress();
        armDrainTimerIfNeeded();
        armLivenessTimerIfNeeded();
        armSweepIfNeeded(); // the last forwarder or bridge leaves a deadline
    }

    @Override
    public void onSessionMessage(ClientSession session, long timestamp, DirectBuffer buffer,
                                 int offset, int length, Header header) {
        beforeEntry();
        applicationCallbackDepth++;
        try {
            applyOnSessionMessage(session, timestamp, buffer, offset, length, header);
            publishRecorded();
        } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
            haltPrincipalLess(principalLess);
            throw principalLess;
        } catch (final ClusterTimeHalt halted) {
            throw halted; // already logged, latched and ran failFast
        } catch (RuntimeException | Error failure) {
            // The demuxer already classified this: decode poison never gets here (dropped + counted), so
            // anything that does is an APPLICATION FAULT after a possible mutation. Close readiness in
            // THIS callback, log the evidence (hooks will not run), stop the process, and rethrow so
            // Aeron's own accounting sees it too. The 'latch and continue' this replaces left a node
            // applying with /ready 503 and its snapshot cadence stopped. Recovery is restart + replay.
            failApplicationCallback();
            System.err.println("FATAL command application failure: logPosition=" + header.position()
                    + " sessionId=" + (session == null ? -1 : session.id())
                    + " templateId=" + peekTemplateId(buffer, offset, length)
                    + " type=" + failure.getClass().getName() + " message=" + failure.getMessage());
            failFast.run();
            throw failure;
        } finally {
            refusedSessions.clear(); // an apply that threw leaves no close behind
            applicationCallbackDepth--;
        }
    }

    /**
     * The SKIP window in front of the applier. True when {@code kind} at {@code frameEnd} is a frame
     * the restored engine already holds (an engine-mutating frame with {@code end <= P_s}): the caller skips the
     * applier and keeps the transport effects. The first callback of any kind whose frame end is past P_s clears the
     * window (counted once). The positions are the frame-end stamps: {@code header.position()} or the live
     * {@code cluster.logPosition()}.
     */
    private boolean skipped(final com.openexchange.cluster.log.FrameKind kind, final long frameEnd) {
        final com.openexchange.cluster.log.SkipWindow w = skipWindow;
        if (w == null) {
            return false;
        }
        if (w.drops(kind, frameEnd)) {
            snapshotModeCounters.drop(kind);
            return true;
        }
        if (frameEnd > w.skipThrough()) {
            skipWindow = null;
            snapshotModeCounters.increment(SnapshotModeCounters.C.SKIP_WINDOW_CLOSED_TOTAL);
            System.out.println("[shadow restore] skip window (.., " + w.skipThrough() + "] closed at " + kind + "@" + frameEnd
                    + ": dropped messages=" + snapshotModeCounters.dropped(com.openexchange.cluster.log.FrameKind.SESSION_MESSAGE) + " timers="
                    + snapshotModeCounters.dropped(com.openexchange.cluster.log.FrameKind.TIMER_EVENT) + " opens=" + snapshotModeCounters.dropped(com.openexchange.cluster.log.FrameKind.SESSION_OPEN)
                    + " closes=" + snapshotModeCounters.dropped(com.openexchange.cluster.log.FrameKind.SESSION_CLOSE));
        }
        return false;
    }

    /**
     * Whether this node is inside a SKIP window: while true {@code onTakeSnapshot} writes a stub whatever the mode, and
     * no shadow producer may serialize (hard rule 12.6; the order and release paths consult it).
     */
    boolean skipWindowActive() {
        return skipWindow != null;
    }

    /**
     * The position an open, close or timer entry is stamped with: the frame end. The 11.10 negative control
     * ({@code rf3StampOff}) hands a stale position instead (the previous open/close/timer frame end, 0 at first), the
     * shape of the base, where such events carried an older frame's position. The service never reads the engine here
     * (ApplierOwnershipGuardTest).
     */
    private long rf3(final long frameEnd) {
        if (!shadowFaults.rf3StampOff) {
            return frameEnd;
        }
        final long stale = rf3PreviousFrameEnd;
        rf3PreviousFrameEnd = frameEnd;
        return stale;
    }

    /** Negative control state only. */
    private long rf3PreviousFrameEnd;

    /** What this member holds that the cluster dropped; null in a rig that was not given one. */
    private com.openexchange.cluster.MemberDroppedEntries droppedEntries;

    /**
     * Set by the launcher before the archive boot: from the first entry on, and before a snapshot, an image or an answer
     * of the state check, this member asks whether its state holds entries that are not in the cluster's log.
     */
    com.openexchange.cluster.MemberDroppedEntries watchDroppedEntries(final java.util.function.Function<
            com.openexchange.cluster.NodeReadiness, com.openexchange.cluster.MemberDroppedEntries> of) {
        droppedEntries = of.apply(readiness);
        shadowProducer.droppedEntries(droppedEntries.guard());
        return droppedEntries;
    }

    private String droppedEntriesMetrics() {
        final com.openexchange.cluster.MemberDroppedEntries dropped = droppedEntries;
        return dropped == null ? "" : dropped.metrics("core");
    }

    /** Before an entry is applied. */
    private void beforeEntry() {
        ensureApplicationHealthy();
        if (droppedEntries != null) {
            droppedEntries.guard().entry(cluster.logPosition());
        }
    }

    /** At a change of role, and before and after a snapshot is written: a snapshot this refuses is never one. */
    private void checkDroppedEntries() {
        if (droppedEntries != null) {
            droppedEntries.guard().check();
        }
    }

    /** @param ahead the image above the snapshot that this state came from, or null */
    private void restoredState(final com.openexchange.cluster.shadow.ShadowHeader ahead) {
        if (droppedEntries == null) {
            return;
        }
        if (ahead == null) {
            droppedEntries.guard().startedAt(cluster.logPosition());
        } else {
            droppedEntries.guard().startedAt(ahead.leadershipTermId(), ahead.logPosition());
        }
    }

    private void ensureApplicationHealthy() {
        if (applicationCallbackFailed) {
            throw new IllegalStateException("Application callback already failed; restart required");
        }
    }

    /** Latch AND close readiness now, not on the next background tick. */
    private void failApplicationCallback() {
        applicationCallbackFailed = true;
        // A named halt keeps its own reason: the readiness keeps only the last one it was given.
        readiness.unavailable(namedHaltReason != null ? namedHaltReason : "application-callback-failed");
    }

    private int peekTemplateId(DirectBuffer buffer, int offset, int length) {
        return length >= MessageHeaderDecoder.ENCODED_LENGTH && offset >= 0
                && length <= buffer.capacity() - offset
                ? peekHeaderDecoder.wrap(buffer, offset).templateId() : -1;
    }

    private void applyOnSessionMessage(ClientSession session, long timestamp, DirectBuffer buffer,
                                 int offset, int length, Header header) {
        requireClusterTime("session message");
        // Service-thread cost, apply and drain timed separately (measurement input). Diagnostic
        // nanoTime only: nothing here feeds replicated state. Sampled per CORE_APPLY_SAMPLE_SHIFT
        // (default: every message).
        boolean sampled = false;
        int templateId = -1;
        long dispatchStartNs = 0L;
        long dispatchEndNs = 0L;
        if (skipped(com.openexchange.cluster.log.FrameKind.SESSION_MESSAGE, header.position())) {
            // SKIP window: the engine already holds this frame (end <= P_s). Transport effects only; the
            // registry is at P_s, so the R0 ingress check below would compare it with an older container state.
            drainEgress();
            armDrainTimerIfNeeded();
            armLivenessTimerIfNeeded();
            armSweepIfNeeded();
            return;
        }
        if (session != null && !applier.holdsSession(session.id())) {
            // (R0, ingress frame): a container session with no registry row. Every SessionOpen the
            // registry applied has a class (the applier's kit gate), so this is a divergence between the container's
            // sessions and the replicated table: halt, never serve. A null session (an id the container does not
            // hold) keeps: dispatched with no authority.
            com.openexchange.cluster.auth.PrincipalGate.requireClass(null, "ingress frame", session.id(),
                    header.position());
        }
        // The origin context: while the engine applies this command, request-scoped egress goes to
        // THIS session. Cleared in
        // a finally so a throwing apply cannot leak one command's origin onto the next.
        originSession = session;
        sampled = nodeMetrics.shouldSample();
        if (sampled) {
            templateId = length >= MessageHeaderDecoder.ENCODED_LENGTH
                    ? peekHeaderDecoder.wrap(buffer, offset).templateId() : -1;
            dispatchStartNs = System.nanoTime();
        }
        try {
            // Deterministic on every replica: decode -> domain command -> engine mutation. The apply
            // only queues its egress; the offers happen in the drain below, off the apply's critical
            // section.
            applier.onSessionMessage(session == null ? -1L : session.id(), header.position(), timestamp,
                    buffer, offset, length);
            showExchange();
        } finally {
            originSession = null;
        }
        if (sampled) {
            dispatchEndNs = System.nanoTime();
        }
        drainEgress();
        if (sampled) {
            nodeMetrics.recordMessage(templateId, dispatchEndNs - dispatchStartNs,
                    System.nanoTime() - dispatchEndNs, header.position());
        }
        closeRefusedSessions();
        armDrainTimerIfNeeded();
        armLivenessTimerIfNeeded();
        armSweepIfNeeded();
    }

    @Override
    public void onTimerEvent(long correlationId, long timestamp) {
        beforeEntry();
        applicationCallbackDepth++;
        try {
            applyOnTimerEvent(correlationId, timestamp);
        } catch (final ClusterTimeHalt halted) {
            throw halted;
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
    }

    private void applyOnTimerEvent(long correlationId, long timestamp) {
        requireClusterTime("timer event");
        final int kind = CoreLogApplier.timerKind(correlationId);
        final long logPosition = cluster == null ? -1L : cluster.logPosition();
        final boolean drop = skipped(com.openexchange.cluster.log.FrameKind.TIMER_EVENT, logPosition);
        if (kind == CoreLogApplier.TIMER_SWEEP) {
            // Replicated: a TimerEvent is a log entry, so every member pops the same entries at the same
            // log time; only the leader re-arms, and only while something is left to sweep.
            sweepArmed = false;
            final int before = engine.deadlines().size();
            if (!drop) {
                sweepTimerFires++;
                applier.onTimerEvent(correlationId, rf3(logPosition), timestamp);
                showExchange();
            }
            drainEgress();
            armDrainTimerIfNeeded();
            if (engine.sweepIsBehind()) {
                armSweepIfNeeded(0L);
            } else {
                paceSweeps(before - engine.deadlines().size());
                armSweepIfNeeded();
            }
            return;
        }
        if (kind == CoreLogApplier.TIMER_START_CHECK) {
            // Replicated like the sweep: the check of the leader's own term closes at this entry on every member.
            if (!drop) {
                applier.onTimerEvent(correlationId, rf3(logPosition), timestamp);
                showExchange();
            }
            drainEgress();
            armDrainTimerIfNeeded();
            armSweepIfNeeded();
            return;
        }
        if (!drop) {
            applier.onTimerEvent(correlationId, logPosition, timestamp);
        }
        if (kind == CoreLogApplier.TIMER_DRAIN) {
            // The backstop: a back-pressured consumer that freed up with no further ingress is drained here, and the
            // chain continues only while something is still pending after this drain.
            drainTimerArmed = false;
            drainTimerFires++;
            final long drainStartNs = System.nanoTime();
            drainEgress();
            nodeMetrics.recordTimerDrain(System.nanoTime() - drainStartNs);
            updateEgressCounters();
            reportEgressPressure(timestamp);
            armDrainTimerIfNeeded();
        } else if (kind == CoreLogApplier.TIMER_LIVENESS) {
            // The log's heartbeat: the TimerEvent itself is the point. It also refreshes the egress counters and the
            // metrics publication of an idle node (every member sees the event).
            livenessTimerArmed = false;
            livenessTimerFires++;
            drainEgress();
            updateEgressCounters();
            reportEgressPressure(timestamp);
            nodeMetrics.publish();
            armDrainTimerIfNeeded();
            armLivenessTimerIfNeeded();
        }
    }

    @Override
    public void onTakeSnapshot(ExclusivePublication snapshotPublication) {
        ensureApplicationHealthy();
        checkDroppedEntries();
        applicationCallbackDepth++;
        try {
            LongWork.serving(this::serveClient, () -> applyOnTakeSnapshot(snapshotPublication));
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
        if (shadowFaults.afterTakeSnapshot != null) {
            shadowFaults.afterTakeSnapshot.run(); // Q9 drill seam only (Faults.NONE leaves it null)
        }
    }

    /**
     * Before anything of the snapshot is written, in either snapshot mode and in a replay too: this member's archive has
     * recorded every money and order record appended before it. A restart replays the log from the snapshot on, so a
     * record missing here could never be written again. Member-local: how long it takes reaches a metric, never the
     * image. A writer that is stuck ends the member and this throws; Aeron then acknowledges the snapshot without a
     * recording, which the consensus module refuses, so the recording log never names it.
     */
    private long awaitJournalsRecorded() {
        if (orderJournal != null) {
            orderJournal.sampleLagAtSnapshot();
        }
        if (ncSnapshotIgnoresJournals) {
            return 0;
        }
        final long waitedNs = (moneyJournal == null ? 0 : moneyJournal.awaitRecorded(engine.getJournalSeq()))
                + (orderJournal == null ? 0 : orderJournal.awaitRecorded());
        nodeMetrics.stampSnapshotJournalWait(waitedNs);
        return waitedNs;
    }

    private void applyOnTakeSnapshot(ExclusivePublication snapshotPublication) {
        final long journalWaitNs = awaitJournalsRecorded();
        final long startNs = System.nanoTime();
        final long actionPosition = cluster.logPosition();
        skipped(com.openexchange.cluster.log.FrameKind.CLUSTER_ACTION, actionPosition); // closes a window past P_s
        // Negative control only: windowClauseOff ignores the window (the 3.3 window clause off)
        final boolean inWindow = skipWindow != null && !shadowFaults.windowClauseOff;
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
        final boolean stub = (snapshotMode == SnapshotMode.SHADOW && leadershipTermId >= 0) || inWindow;
        if (snapshotMode == SnapshotMode.SHADOW && !stub) {
            // a FULL-path restore keeps leadershipTermId = -1 until the next term event (pre-existing hole N2, 6.5);
            // a stub cannot carry an unknown term, and a full image is always a valid restore (D3: counted)
            snapshotModeCounters.increment(SnapshotModeCounters.C.SNAPSHOT_FULL_TERM_UNKNOWN_TOTAL);
            System.err.println("[SNAPSHOT] CRITICAL: SNAPSHOT_MODE=shadow but this node's leadershipTermId is unknown (-1, "
                    + "the full-path hole N2): writing a FULL image at " + actionPosition + " instead of a stub");
        }
        final int length;
        if (stub) {
            // The stub names where the state lives; every field is log-derived (rule 12.11)
            final long hintPs = shadowCounters.get(com.openexchange.cluster.shadow.ShadowCounters.Counter
                    .NEWEST_VERIFIED_POSITION);
            length = new com.openexchange.cluster.shadow.ShadowStub(CoreLogApplier.ENGINE_ID_CORE,
                    cluster.context().clusterId(), new CoreShadowIdentity(engine).genesisId(), leadershipTermId,
                    actionPosition, hintPs >= 0 ? hintPs : -1L, -1L).encodeEnveloped(ShadowRestore.envelope(), buffer);
        } else {
            length = applier.serialize(buffer);
        }
        // The cursor the image just serialized holds: same thread, no apply in between. A stub holds no feed state
        // (and inside a skip window the live engine can be ahead of P_cm), so it reports none, like the hash.
        final long feedCursor = stub ? com.openexchange.core.infrastructure.metrics.CoreNodeMetrics.UNKNOWN_FEED_CURSOR
                : engine.metricsView().feedCursor();
        final long feedEpoch = stub ? com.openexchange.core.infrastructure.metrics.CoreNodeMetrics.UNKNOWN_FEED_EPOCH
                : engine.metricsView().feedBoundEpoch();
        final long serializedNs = System.nanoTime();
        // The CRC32C the envelope already carries over the payload; a stub carries no state, so no hash
        final long stateHash = stub ? com.openexchange.core.infrastructure.metrics.CoreNodeMetrics.UNKNOWN_HASH
                : snapshotStateHash(buffer, length);

        // Chunked, like the matching engine's fix: a single offer() throws
        // IllegalArgumentException the moment the payload exceeds the publication's
        // maxMessageLength (snapshot term / 8: 8 MiB at the 64m default, 128 KiB on a 1m term).
        // Every member snapshots at the same log position, so an oversize single offer fenced ALL
        // nodes at once and the log was never pruned again. Splitting into maxMessageLength-sized
        // messages keeps every offer legal; a payload that fits is still one message, byte-identical
        // to the historical path. The receiver (loadSnapshot) reassembles by raw concatenation.
        final int chunks = offerSnapshotChunked(snapshotPublication, buffer, length, idleStrategy);
        final long offeredNs = System.nanoTime();

        // Do not return until the archive has the bytes on disk: a node killed between the offer
        // and the archive flush would prune a snapshot the recording log already points at and
        // fail recovery with "unknown recording id" (matching engine forensic, 2026-07-02).
        // Skipped for a stub. Aeron's own agent awaits the recording right after this callback
        // returns (CSA:1004-1006, 1021-1038: RecordingPos up to the publication position, plus a stop check), which
        // covers the same forensic; the full path keeps this wait unchanged.
        if (stub) {
            snapshotModeCounters.increment(SnapshotModeCounters.C.AWAIT_RECORDED_SKIPPED_TOTAL);
        } else {
            awaitSnapshotRecorded(snapshotPublication);
        }
        final long recordedNs = stub ? offeredNs : System.nanoTime();
        snapshotModeCounters.increment(stub ? SnapshotModeCounters.C.SNAPSHOT_STUB_TOTAL : SnapshotModeCounters.C.SNAPSHOT_FULL_TOTAL);
        if (inWindow) {
            snapshotModeCounters.increment(SnapshotModeCounters.C.SNAPSHOT_IN_SKIP_WINDOW_TOTAL);
        }
        publishedGenesisId = new CoreShadowIdentity(engine).genesisId();

        // The follower producer: after the stub was offered, before the callback returns (S(P_cm) exactly)
        final String shadow;
        final long shadowStartNs = System.nanoTime();
        if (shadowFaults.produceOutsideCallback && stub) {
            pendingOutsideCallbackPosition = actionPosition;
            shadow = "deferred";
        } else {
            shadow = shadowProducer.onClusterAction(actionPosition, stub, inWindow, cluster.memberId(), cluster.time(),
                    applicationCallbackDepth, 0, applier,
                    new CoreShadowIdentity(engine));
        }
        final long shadowMs = (System.nanoTime() - shadowStartNs) / 1_000_000;

        System.out.println("[SNAPSHOT] accounts=" + engine.accountCount() + " bytes=" + length
                + " chunks=" + chunks + " maxMessageLength=" + snapshotPublication.maxMessageLength()
                + " journalWaitUs=" + (journalWaitNs / 1_000)
                + " serializeMs=" + ((serializedNs - startNs) / 1_000_000)
                + " offerMs=" + ((offeredNs - serializedNs) / 1_000_000)
                + " recordMs=" + ((recordedNs - offeredNs) / 1_000_000)
                + " logPosition=" + cluster.logPosition() + " kind=" + (stub ? "stub" : "full")
                + (inWindow ? " inSkipWindow=true" : "") + " shadow=" + shadow + " shadowSerializeMs=" + shadowMs);
        nodeMetrics.stampSnapshot(System.currentTimeMillis(), length, chunks, serializedNs - startNs,
                offeredNs - serializedNs, recordedNs - offeredNs, cluster.logPosition(), stateHash, feedCursor,
                feedEpoch);

        // The baseline for the next snapshot, on EVERY member and whoever asked for this one.
        checkDroppedEntries();
        snapshotCadence.snapshotTaken(cluster.logPosition(), System.nanoTime());
    }

    /**
     * Offer a serialized snapshot as one or more Aeron messages, each no larger than the
     * publication's {@code maxMessageLength}. Package-private and static so the multi-chunk
     * transport path is unit-testable against a real Aeron publication
     * ({@code SnapshotChunkingTransportTest}). One overall deadline covers every chunk, so a wedged
     * publication fails loudly instead of parking the service thread forever (the old loop retried
     * every negative result with no bound). Chunk count is a node-local I/O detail: each member splits
     * with its own {@code maxMessageLength} and the receiver concatenates, so there is deliberately
     * no cross-node framing.
     *
     * @return the number of messages offered
     */
    static int offerSnapshotChunked(final ExclusivePublication snapshotPublication,
                                    final DirectBuffer buffer, final int length,
                                    final IdleStrategy idleStrategy) {
        final int maxLen = snapshotPublication.maxMessageLength();
        final long allowedMs = com.openexchange.cluster.shadow.ImageTime.allowedMs(SNAPSHOT_OFFER_DEADLINE_MS, length);
        final long giveUpWallMs = System.currentTimeMillis() + allowedMs;
        int sent = 0;
        int chunks = 0;
        long attempts = 0;
        idleStrategy.reset();
        while (sent < length) {
            final int chunk = Math.min(maxLen, length - sent);
            long result;
            while ((result = snapshotPublication.offer(buffer, sent, chunk)) < 0) {
                if (result == ExclusivePublication.CLOSED
                        || result == ExclusivePublication.MAX_POSITION_EXCEEDED) {
                    throw new IllegalStateException("failed to offer core snapshot: result=" + result
                            + " sent=" + sent + "/" + length + " bytes");
                }
                attempts++;
                if (System.currentTimeMillis() > giveUpWallMs) {
                    throw new IllegalStateException("core snapshot offer stuck after "
                            + allowedMs + "ms: lastResult=" + result
                            + " attempts=" + attempts + " sent=" + sent + "/" + length + " bytes");
                }
                idleStrategy.idle();
            }
            sent += chunk;
            chunks++;
        }
        return chunks;
    }

    /**
     * Block until the Archive's recording of the snapshot publication has ingested every byte we
     * offered ({@code recordingPosition >= publication.position()}), or fail after a bounded wait.
     */
    private void awaitSnapshotRecorded(final ExclusivePublication snapshotPublication) {
        final long writtenPosition = snapshotPublication.position();
        if (writtenPosition <= 0) {
            return;
        }
        SnapshotRecordingWait.await(cluster.aeron().countersReader(), ownArchiveId.getAsLong(),
                snapshotPublication.channel(), snapshotPublication.streamId(), snapshotPublication.sessionId(),
                writtenPosition, com.openexchange.cluster.shadow.ImageTime.allowedMs(SNAPSHOT_RECORD_DEADLINE_MS,
                        writtenPosition), idleStrategy);
    }

    @Override
    public void onNewLeadershipTermEvent(long leadershipTermId, long logPosition, long timestamp, long termBaseLogPosition,
                                         int leaderMemberId, int logSessionId, TimeUnit timeUnit, int appVersion) {
        if (droppedEntries != null) {
            droppedEntries.guard().newTerm(leadershipTermId, termBaseLogPosition, logPosition);
        }
        // Seen live and during replay (in log order): the latest term names the timer ids this node arms as leader.
        this.leadershipTermId = leadershipTermId;
        this.termBaseLogPosition = termBaseLogPosition;
        shadowProducer.onNewLeadershipTermEvent(leadershipTermId, leaderMemberId); // the cross-check of the wire id
        skipped(com.openexchange.cluster.log.FrameKind.NEW_LEADERSHIP_TERM, logPosition); // never dropped; closes a SKIP window past P_s
        // Never fenced at the base: a latched applier refuses every entry, so a term event on a stopped node stays silent.
        if (!applier.failed() && namedHaltReason == null) {
            // The log's unit: bound at the first term event without a snapshot, re-checked at every later one (a
            // mismatch with the configured or the bound unit halts here, before the term's entries).
            bindClusterTime(timeUnit, "term " + leadershipTermId + " event");
            applier.onNewLeadershipTermEvent(leadershipTermId, logPosition, timestamp, timeUnit, appVersion);
            showExchange();
            // The log never goes idle while there is a leader. The new leader arms its
            // liveness tick at its own term's first log entry instead of waiting for the next ingress message, so a
            // quiet cluster's cluster time keeps ticking every LIVENESS_TICK_MS after an election (the replica's
            // time-lag readiness reads it). Aeron refuses scheduleTimer inside onRoleChange (CSA:748-760,
            // :1243-1249); this log callback is the first legal one after the gain, and the term id is already this
            // term's. A follower (and any node replaying) is not leader: a no-op. Same id, same site. The drain
            // backstop is not armed here: onRoleChange emptied every queue, so nothing is pending.
            armLivenessTimerIfNeeded();
            passOwnStartCheck();
            // Money path, same shape: the deadline sweep is re-armed here too, so GTD and
            // deadline expiry never wait for the next ingress after a failover. A no-op while the index is empty, on
            // a follower, or when already armed. Same id (termTimerId(SWEEP_TIMER_BASE)), same site: no new timer.
            armSweepIfNeeded();
            // The start check of this term was announced (sessions of the leader before may still be attached).
            drainEgress();
            armDrainTimerIfNeeded();
        }
    }

    /**
     * Does this member apply entries for the first time? Not while it replays its own log after a start: that ends before
     * the first election this process sees finished. For log lines and the watch on the match engine's clock only.
     */
    private boolean liveLog() {
        return isLeader || consensusReadiness != null && consensusReadiness.sawElectionBefore(Long.MAX_VALUE);
    }

    /**
     * The leader of a new term whose process already saw an election end in an earlier one has lost nothing: it says so
     * with a timer entry named after its term, due at once, and the check of its own term closes there on every member.
     * A leader that came from its own disk says nothing, and the check waits for its answers.
     */
    private void passOwnStartCheck() {
        if (!isLeader || cluster == null || consensusReadiness == null || engine.openStartChecks() == 0
                || !consensusReadiness.sawElectionBefore(leadershipTermId) || diesBeforeOwnPass.getAsBoolean()) {
            return;
        }
        idleStrategy.reset();
        while (!cluster.scheduleTimer(termTimerId(CoreLogApplier.START_CHECK_TIMER_BASE), cluster.time())) {
            idleStrategy.idle();
        }
    }

    @Override
    public void onRoleChange(Cluster.Role newRole) {
        ensureApplicationHealthy();
        checkDroppedEntries();
        applicationCallbackDepth++;
        try {
            applyOnRoleChange(newRole);
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
    }

    private void applyOnRoleChange(Cluster.Role newRole) {
        this.isLeader = newRole == Cluster.Role.LEADER;
        nodeMetrics.setRole(newRole.code());
        // A live role also means recovery is behind us; CANDIDATE withdraws
        // readiness, which is exactly when a rolling restart has to wait.
        readiness.roleChanged(newRole);
        // A member that is no longer leader drops any snapshot request it was
        // waiting on: the consensus module reads that toggle only while leading.
        snapshotCadence.roleChanged(isLeader);
        // A write in flight when this node becomes LEADER is aborted; the writer purges the partial recording
        shadowProducer.onRoleChange(isLeader);
        // Anything still queued belongs to a leadership this node no longer holds: a demoted node
        // cannot offer, and consumers resynchronise through the snapshot-request messages.
        for (int i = 0; i < egressQueues.length; i++) {
            egressQueues[i].reset();
        }
        // Always re-arm from scratch. Only the leader really schedules (a follower's scheduleTimer is a
        // no-op). Pending timers live in the consensus module (its snapshot carries them and they survive a leader
        // change, firing under their old term's id), but the armed flags are this node's own and never snapshotted,
        // so clearing them guarantees the next legal callback arms exactly one fresh liveness tick under the new
        // term's id: the new term's NewLeadershipTermEvent (scheduling is refused inside onRoleChange itself), else
        // the next session callback. An old-term timer that still fires is harmless: its kind re-arms under the
        // current id.
        // This is match#26's fix: missing it leaves a leader whose log never ticks. The drain backstop and the
        // deadline sweep follow the same rule (K3-D): clear here, re-arm from the next legal callback while egress is
        // pending or the index is non-empty.
        drainTimerArmed = false;
        livenessTimerArmed = false;
        sweepArmed = false;
        sweepPace = sweepPeriod;
    }

    /**
     * Start the kit's sampler of Aeron's duty-cycle and snapshot-duration counters: a daemon thread of its own that
     * reads the media driver's counters file once a second through its own read-only mapping (both driver modes).
     * This call opens the mapping and starts the thread; nothing of it runs on the service thread afterwards. Loud
     * and not fatal when it cannot start: the series are then absent from /metrics.
     */
    private void startStallMetrics(final Cluster cluster) {
        try {
            final com.openexchange.cluster.StallMetrics stall = com.openexchange.cluster.StallMetrics.open("core",
                    cluster.aeron().context().aeronDirectoryName(), cluster.context().clusterId(),
                    cluster.context().serviceId());
            stall.start();
            stallMetrics = stall;
        } catch (final Throwable t) {
            System.err.println("CORE CRITICAL: the duty-cycle metrics did not start: /metrics has no"
                    + " core_*_max_cycle_time and core_snapshot_*_duration series on this member: " + t);
        }
    }

    @Override
    public void onTerminate(Cluster cluster) {
        applicationCallbackDepth++;
        try {
            applyOnTerminate(cluster);
        } catch (RuntimeException | Error failure) {
            failApplicationCallback();
            throw failure;
        } finally {
            applicationCallbackDepth--;
        }
    }

    private void applyOnTerminate(Cluster cluster) {
        readiness.stopping();
        if (consensusReadiness != null) { consensusReadiness.close(); }
        if (logPruner != null) {
            logPruner.stop();
        }
        final com.openexchange.cluster.journal.JournalRetentionAgent retention = journalRetention;
        if (retention != null) {
            retention.stop();
        }
        final com.openexchange.cluster.StallMetrics stall = stallMetrics;
        if (stall != null) {
            stallMetrics = null;
            stall.close(); // stops its thread and releases its mapping of the counters file
        }
        final MemberShadowHousekeeping hk = shadowHousekeeping;
        if (hk != null) {
            hk.close(); // releases this archive's one purge owner (C9)
        }
        if (nodeEndpoint != null) {
            nodeEndpoint.stop();
        }
        if (stateCheck != null) {
            stateCheck.close();
        }
        final com.openexchange.core.infrastructure.status.ConfigStatusWriter statusWriter = configStatusWriter;
        if (statusWriter != null) {
            configStatusWriter = null; // a later onStart starts a new writer
            statusWriter.close(); // writes what is pending (bounded wait), then stops its thread
            configStatusClosedFailures += statusWriter.failures(); // the count survives the writer
        }
        closeQuietly(egressPendingBytes);
        closeQuietly(egressBackPressured);
        closeQuietly(egressPeakPendingBytes);
    }

    private static void closeQuietly(Counter counter) {
        if (counter != null) {
            try {
                counter.close();
            } catch (final RuntimeException ignored) {
                // shutting down; a counter that cannot be released must not mask the real reason
            }
        }
    }

    private void loadSnapshot(Image snapshotImage) {
        final ExpandableArrayBuffer collector = new ExpandableArrayBuffer();
        final MutableInteger length = new MutableInteger(0);
        // The snapshot is one OR MORE Aeron messages (chunked on the way out to stay under
        // maxMessageLength). FragmentAssembler reassembles each message from its MTU fragments; the
        // messages are then ACCUMULATED, in arrival order, into one contiguous payload that is decoded
        // once. A single ExclusivePublication wrote them, so the concatenation is byte-identical to
        // BalanceSnapshotCodec.serialize's output. Decoding the first message alone (the old
        // behaviour) would silently restore a truncated ledger the moment a snapshot spans two chunks.
        final FragmentHandler handler = (buffer, offset, len, header) -> {
            collector.putBytes(length.value, buffer, offset, len);
            length.value += len;
        };
        final io.aeron.FragmentAssembler assembler = new io.aeron.FragmentAssembler(handler);
        idleStrategy.reset();
        int polls = 0;
        while (true) {
            LongWork.serve(); // the idle strategy does it only when nothing came
            final int fragments = snapshotImage.poll(assembler, 64);
            polls++;
            if (snapshotImage.isEndOfStream()) {
                // Drain anything the image delivered together with end-of-stream.
                while (snapshotImage.poll(assembler, 64) > 0) {
                    polls++;
                }
                break;
            }
            if (fragments == 0 && snapshotImage.isClosed()) {
                // Same guard as Aeron's own ClusteredServiceAgent.loadState: an image that went away
                // without end-of-stream would otherwise park the service thread here forever.
                throw new IllegalStateException("core snapshot image closed before end-of-stream: "
                        + length.value + " byte(s) received at position " + snapshotImage.position());
            }
            idleStrategy.idle(fragments);
        }
        System.out.println("[SNAPSHOT] reassembled " + length.value + " byte(s) in " + polls
                + " poll(s) from image position " + snapshotImage.position());
        restoreFromImage(collector, length.value);
    }

    /**
     * Restore from a reassembled snapshot image: open the kit envelope (magic, version, length, CRC32C),
     * decode the v4 payload, require it to end exactly where the envelope says, then verify the ledger
     * invariants. Any refusal is logged with its reason and stops the node through {@link #failFast}: a
     * node must not run on a snapshot it could not verify (hardening B1.2 step 5). A bare payload is
     * refused like any other corruption; there is no legacy pass-through (clean genesis).
     */
    void restoreFromImage(final DirectBuffer image, final int imageLength) {
        final long appliedBefore = configAppliedEntries;
        restoreImage(image, imageLength);
        showExchange();
        if (configAppliedEntries == appliedBefore) {
            submitRestoredConfigStatus(); // a tail that applied a config entry already handed over the newer value
        }
    }

    private void restoreImage(final DirectBuffer image, final int imageLength) {
        try {
            // The envelope first (magic, version, length, CRC32C), then the first payload long decides.
            if (imageLength <= 0) {
                throw new IllegalStateException("core snapshot image is empty");
            }
            final ShadowRestore.Peek peek = ShadowRestore.peek(image, imageLength);
            if (peek.stub()) {
                restoreFromStub(image, peek.payloadOffset(), peek.payloadLength());
                return;
            }
            peek.requireFullImage(applier.layouts());
            // Empty image, envelope, decode, framing and invariants are all checked by the applier.
            try {
                applier.restore(image, imageLength);
            } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
                haltPrincipalLess(principalLess); // a restored session row without a principal (section 9)
                throw principalLess;
            }
            // Until the first replayed frame the engine's position is the image's, P_cm
            applier.stampLogPosition(cluster == null ? 0L : cluster.logPosition());
            // The identity of the image this node now runs on: the bytes some member wrote at this position
            // ... and the feed cursor it holds: read before any replayed frame can move it
            nodeMetrics.stampRestoredSnapshot(cluster == null ? -1L : cluster.logPosition(),
                    snapshotStateHash(image, imageLength), engine.metricsView().feedCursor(),
                    engine.metricsView().feedBoundEpoch());
            snapshotModeCounters.set(SnapshotModeCounters.C.RESTORE_PATH, SnapshotModeCounters.PATH_FULL);
            checkJournalsBeyondLogAfterFullRestore();
            checkMoneyJournalAfterFullRestore();
            checkOrderJournalAfterFullRestore();
            checkJournalCut();
            final BalanceSnapshotCodec.Decoded decoded = applier.lastRestored();
            System.out.println("[SNAPSHOT] restored orders=" + engine.orders().orders().size() + " accounts=" + decoded.accountCount
                    + " holds=" + decoded.holdCount + " lastAppliedTradeId=" + decoded.lastAppliedTradeId
                    + " consumePosition=" + decoded.consumePosition + " journalSeq=" + decoded.journalSeq
                    + " lastLogTime=" + decoded.lastLogTime + " sections=" + decoded.sectionCount
                    + " deadlines=" + engine.deadlines().size() + " enveloped=true verified=true path=FULL");
        } catch (final RuntimeException failure) {
            throw restoreFailed(failure, imageLength);
        }
    }

    /**
     * What a failed restore does, once: a principal-less session and a {@code [CLUSTER-TIME]} halt (a shadow tail's
     * term event of another unit) already named their halt and ran the FATAL seam, and are only rethrown; an image of
     * another cluster time unit halts by name ({@code cluster-time-unit}); a restore protocol halt and any other
     * refusal latch the callback, print and stop the node.
     */
    RuntimeException restoreFailed(final RuntimeException failure, final int imageLength) {
        if (failure instanceof com.openexchange.cluster.auth.PrincipalLessSessionException
                || failure instanceof ClusterTimeHalt) {
            return failure;
        }
        if (failure instanceof ClusterTimeUnitRefused unit) {
            try {
                haltClusterTime(unit.getMessage());
            } catch (final ClusterTimeHalt halted) {
                return halted;
            }
        }
        failApplicationCallback();
        if (failure instanceof JournalRefused) {
            System.err.println(failure.getMessage());
            failFastIncompatible.run(); // the next start would find the same: 78, never restarted by the units
            return failure;
        }
        if (failure instanceof ShadowRestore.Halt) {
            System.err.println(failure.getMessage());
        } else {
            System.err.println("FATAL snapshot refused: " + failure.getMessage()
                    + " (imageLength=" + imageLength + "); this node will not serve an unverified ledger");
        }
        failFast.run();
        return failure;
    }

    /**
     * The state hash of a sealed full image: the payload CRC32C from the kit envelope trailer, unsigned. No traversal,
     * no allocation. Telemetry only: an image without a readable envelope reports no hash instead of failing the
     * callback (the restore and the take verify or write the envelope themselves).
     */
    private long snapshotStateHash(final DirectBuffer image, final int imageLength) {
        final long crc;
        try {
            crc = com.openexchange.cluster.SnapshotEnvelope.sealedCrc(image, imageLength);
        } catch (final IllegalArgumentException noEnvelope) {
            System.err.println("[SNAPSHOT] no state hash: " + noEnvelope.getMessage());
            return com.openexchange.core.infrastructure.metrics.CoreNodeMetrics.UNKNOWN_HASH;
        }
        if (shadowFaults.stateHashMixesMemberId && cluster != null) {
            return (crc ^ (0x9E37_79B9L * (cluster.memberId() + 1))) & 0xFFFF_FFFFL; // negative control only
        }
        return crc;
    }

    /**
     * The image is a stub; restore this node from its own shadows and log (EQUAL, SKIP,
     * TAIL, virtual genesis) or halt. Inside {@code onStart}, before the service acks.
     */
    private void restoreFromStub(final DirectBuffer image, final int payloadOffset, final int payloadLength) {
        if (cluster == null) {
            throw new ShadowRestore.Halt("FATAL shadow restore: a stub image needs the cluster context (onStart)");
        }
        final com.openexchange.cluster.shadow.ShadowStub stub = ShadowRestore.decodeStub(image, payloadOffset,
                payloadLength, CoreLogApplier.ENGINE_ID_CORE, cluster.context().clusterId(), cluster.logPosition());
        System.out.println("[SNAPSHOT] stub P_cm=" + stub.logPosition() + " term=" + stub.leadershipTermId()
                + " genesisId=" + stub.genesisId() + " hintPs=" + stub.hintPs() + " (SNAPSHOT_MODE=" + snapshotMode.text() + ")");
        final ShadowRestore restore = new ShadowRestore(
                new ShadowRestore.Inputs(cluster.context().clusterDir(), cluster.context().archiveContext(),
                        cluster.context().clusterId(), cluster.logPosition()),
                CoreMemberShadowEngine.INSTANCE, new CoreRestorableEngine(applier, livePublisher != null ? livePublisher
                        : version -> NoopCoreEventSink.INSTANCE, orderJournalRule(), moneyJournal == null
                        ? CoreRestorableEngine.MoneyJournalCheck.NOT_JOURNALED
                        : restoredMoneyJournal(), beyondLogRule(), () -> {
                    checkJournalCut();
                    startJournals();
                }),
                snapshotModeSettings, snapshotModeCounters, shadowCounters, shadowVerdicts, shadowFaults,
                term -> this.leadershipTermId = term,
                text -> {
                    failApplicationCallback();
                    System.err.println(text);
                    failFast.run();
                },
                startupPull()).tailReadBudget(tailReadBudget)
                .clusterTimeUnit(this::bindClusterTime);
        final ShadowRestore.Outcome outcome;
        try {
            outcome = restore.run(stub);
        } catch (final com.openexchange.cluster.auth.PrincipalLessSessionException principalLess) {
            haltPrincipalLess(principalLess); // a restored or tail-replayed session without a principal
            throw principalLess;
        }
        this.leadershipTermId = outcome.leadershipTermId();
        this.termBaseLogPosition = ShadowRestore.termBase(cluster.context().clusterDir(), outcome.leadershipTermId());
        this.skipWindow = outcome.window();
        this.restoredAhead = outcome.window() == null ? null : outcome.header();
    }

    private CoreRestorableEngine.MoneyJournalCheck restoredMoneyJournal() {
        return new CoreRestorableEngine.MoneyJournalCheck() {
            @Override
            public void check(final java.util.function.Supplier<com.openexchange.cluster.journal.JournalTail.Result> tail,
                              final long restoredSeq, final String path) {
                checkMoneyJournal(tail == null ? null : tail.get(), restoredSeq, path);
            }

            @Override
            public boolean endsBelow(
                    final java.util.function.Supplier<com.openexchange.cluster.journal.JournalTail.Result> tail,
                    final long restoredSeq) {
                final com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range missing =
                        MoneyJournalRestoreRule.missingAtTheEnd(tail.get(), restoredSeq);
                return missing != null && !missing.equals(acceptedMoneyJournalHole);
            }
        };
    }

    /** The 3b inputs: the pull rows of this node, its host, its role and the readiness detail. */
    private ShadowRestore.StartupPull startupPull() {
        final com.openexchange.cluster.shadow.ShadowPullSettings ps;
        try {
            ps = pullSettings();
        } catch (final IllegalArgumentException ownEndpoint) {
            throw new ShadowRestore.Halt("FATAL shadow restore: " + ownEndpoint.getMessage(), ownEndpoint);
        }
        return startupPull(peerArchiveReaders, ps, pullHost(), this::leaderNow, readiness::unavailable,
                p -> startupPuller = p);
    }

    /**
     * The startup pull {@code readers} build. Without readers (a service without ClusterConfig) a disabled pull runs
     * without them, nothing being presented to a peer; an enabled one halts the restore with a named refusal.
     */
    static ShadowRestore.StartupPull startupPull(final PeerArchiveReaders readers,
                                                 final com.openexchange.cluster.shadow.ShadowPullSettings ps,
                                                 final String responseHost,
                                                 final java.util.function.BooleanSupplier leaderNow,
                                                 final java.util.function.Consumer<String> status,
                                                 final java.util.function.Consumer<com.openexchange.cluster.shadow.ShadowPuller> created) {
        if (readers == null) {
            if (!ps.enabled()) {
                return ShadowRestore.StartupPull.disabled();
            }
            throw new ShadowRestore.Halt("FATAL shadow restore: SHADOW_PULL_SOURCES enables the startup pull but this"
                    + " service has no peer-archive readers (ClusterConfig.create wires them): a source archive admits"
                    + " no session without this member's credential");
        }
        return readers.startupPull(ps, responseHost, leaderNow, status, created);
    }

    /** The snapshot image as offered: the v4 payload written at the envelope's payload offset, then sealed. */
    static int encodeSnapshot(final CoreEngine engine, final MutableDirectBuffer buffer,
                              final com.openexchange.cluster.SnapshotEnvelope envelope) {
        return CoreLogApplier.encode(engine, buffer, envelope);
    }

    /** Exposed for tests / diagnostics: deadline sweep timer fires on this node. */
    public long sweepTimerFires() {
        return sweepTimerFires;
    }

    /**
     * Reliable leader-only egress, called from inside the engine's apply: copy the encoded frame into
     * the destination queue(s) and return. Never offer here, because an inline offer means a
     * back-pressured consumer parks the whole deterministic thread.
     *
     * <p><b>Routing.</b> {@code BROADCAST} frames (live balance updates, order events) are copied into
     * every session whose effective mask selects the channel (asked for AND entitled to by its class) and,
     * for a session whose key is scoped to some users, only when the frame is about users that key may act for
     * ({@link com.openexchange.core.infrastructure.publisher.BroadcastScope}). An any-user session costs one
     * flag test; the frame's users are read once, and only when a scoped session wants it. {@code ORIGIN} frames (acks, rejects, query replies)
     * go ONLY to the session whose command is being applied — and go there UNCONDITIONALLY: the
     * registered channel mask narrows broadcast streams, never the replies to a session's own commands
     * (you sent the command, you get its answer). Session count is no longer a multiplier on
     * request-scoped egress, and consumers stop client-filtering foreign acks. Routing is entirely
     * transport-side: it decides which QUEUE a frame lands in; the state machine and the emitted bytes
     * are untouched, so replicas stay byte-identical.</p>
     *
     * <p><b>Delivery contract for request-scoped egress: AT-MOST-ONCE, TO THE ORIGIN.</b> An
     * undelivered frame dies with its session — origin gone here, or discarded on a CLOSED session at
     * offer time — exactly as broadcast frames always have (see
     * {@code SessionEgressQueue#offerFrame}). Recovery for a client that lost its session mid-flight
     * is COMMAND RETRY + engine idempotency + authoritative resync (ledger page queries),
     * never re-delivery: the replicated log is the source of truth, the ack is a delivery
     * optimization.</p>
     */
    private void enqueueEgress(MutableDirectBuffer buffer, int offset, int length, int channel,
                               CoreEventPublisher.Routing routing) {
        final CoreEventPublisher.Egress tap = egressTap;
        if (tap != null) {
            tap.emit(buffer, offset, length, channel, routing);
        }
        // This leader gate is why a TAIL cannot grow the egress queues. The tail runs inside
        // onStart, where isLeader is cluster.role() before any election (a FOLLOWER), so every frame the tail applies
        // returns here before a queue is touched; the 11.2 heap/queue control was dropped for that reason and the
        // gate is pinned by EgressLeaderGateTest instead.
        if (!isLeader || cluster == null) {
            return; // followers replicate state but do not emit client egress
        }
        if (routing == CoreEventPublisher.Routing.ORIGIN) {
            enqueueToOrigin(buffer, offset, length);
            return;
        }
        refreshSessionsIfNeeded();
        final SessionEgressQueue[] queues = egressQueues;
        boolean subjectsRead = false;
        for (int i = 0; i < queues.length; i++) {
            final SessionEgressQueue queue = queues[i];
            if (!queue.wants(channel)) {
                continue; // not subscribed to this channel, or its class is not entitled to it
            }
            if (!queue.anyUser()) {
                // A scoped key sees a frame only about users it may act for (BroadcastScope)
                if (!subjectsRead) {
                    broadcastScope.read(buffer, offset, length);
                    subjectsRead = true;
                }
                if (!broadcastScope.visibleTo(queue.principal())) {
                    continue;
                }
            }
            if (!queue.append(buffer, offset, length)) {
                appendAfterFreeingSpace(queue, buffer, offset, length);
            }
        }
    }

    /**
     * Queue a request-scoped frame for the origin session alone, regardless of its channel mask —
     * there is deliberately no channel here to consult a mask with. Subscription channels exist to
     * narrow BROADCAST streams; they must never let a session accidentally silence the replies to
     * its own commands. Concretely: a session subscribed to only acks and settlements that sends
     * RequestLedgerPage still receives the page. See {@link #enqueueEgress} for the at-most-once delivery contract. An origin that
     * is gone (its queue no longer exists) drops the frame — and in-log-order a session cannot die
     * between its command's ingress and this apply anyway, so the null path is defensive.
     */
    private void enqueueToOrigin(MutableDirectBuffer buffer, int offset, int length) {
        final ClientSession origin = originSession;
        if (origin == null) {
            // Only a session-message dispatch emits request-scoped frames; timers and snapshot load
            // emit none. Surface a violation in test JVMs (surefire enables assertions), stay silent
            // on the money path in production — the log is authoritative either way.
            assert false : "request-scoped egress emitted outside a session-message dispatch";
            return;
        }
        refreshSessionsIfNeeded();
        final SessionEgressQueue queue = egressBySessionId.get(origin.id());
        if (queue == null) {
            return;
        }
        if (!queue.append(buffer, offset, length)) {
            appendAfterFreeingSpace(queue, buffer, offset, length);
        }
    }

    /**
     * There is no room for the frame: this session has reached its own bound, or all sessions together theirs, and then the
     * one that holds most is closed instead. Between two commands the queues of the sessions that keep up are empty, so that
     * is a slow one. Within one command nothing drains: a tick that fires very many stops fills every queue alike, and past
     * the bound it closes a session that did keep up. 256 MiB hold 200,000 stops in one command for five gateway sessions
     * and the forwarder; every further gateway session costs one close, and that consumer resyncs. Every core session owns a resume protocol (RegisterSession requires {@code resumable=true};
     * the C++ gateway resyncs through the log, the forwarder through RequestPendingDispatch, the bridge
     * through QueryFeedPosition), so the session is CLOSED and the engine keeps flowing. Blocking the whole
     * engine on one consumer traded cluster availability for a guarantee no remaining client needs, and
     * it could livelock (an engine parked here rejects ingress, so a consumer waiting on this engine can
     * never drain the queue the engine is blocked on). {@link ClientSession#close()} goes through the
     * consensus module, so followers observe the close deterministically via the log.
     */
    private void appendAfterFreeingSpace(SessionEgressQueue queue, MutableDirectBuffer buffer,
                                         int offset, int length) {
        while (!queue.isFull(length)) {
            // All sessions together have no room. The one that holds most is the cause, whoever asked for the frame.
            SessionEgressQueue most = queue;
            for (int i = 0; i < egressQueues.length; i++) {
                if (egressQueues[i].heldBytes() > most.heldBytes()) {
                    most = egressQueues[i];
                }
            }
            closedAtTotalLimit++;
            closeForRoom(most, egressMemory.noRoom() + ", this one holds most");
            if (queue.append(buffer, offset, length)) {
                return; // also when it was this session: its frames are discarded now
            }
        }
        closeForRoom(queue, "this session at " + egressMemory.sessionLimitBytes() + "B");
    }

    private void closeForRoom(final SessionEgressQueue queue, final String reason) {
        resumableSessionsClosed++;
        System.err.println("CRITICAL: core egress queue full for session=" + queue.sessionId()
                + " via=" + queue.session().responseChannel()
                + " (reason=" + reason + ", held=" + queue.heldBytes() + "B, pending=" + queue.pendingBytes()
                + "B, backPressured=" + queue.backPressureCount()
                + ", resumable=" + queue.isResumable()
                + ") — closing the session instead of blocking the engine; the consumer resyncs on reconnect");
        queue.closeForRoom();
        egressHeldBytes = egressMemory.heldBytes();
    }

    /**
     * Close the sessions this frame refused, after the drain that offered them the refusal: the consensus module sends
     * its CLOSED event at once, and a client that reads it first closes and never reads the refusal. A refusal still
     * back-pressured now does not hold the close; the client counts a close without an answer as a refusal. The close
     * goes through consensus, so every member drops the session at the SessionClose in the log. A request that is not
     * taken is counted and not repeated: the session stays open.
     */
    private void closeRefusedSessions() {
        for (int i = 0, n = refusedSessions.size(); i < n; i++) {
            final ClientSession session = cluster.getClientSession(refusedSessions.getLong(i));
            if (session != null && !session.isClosing()) {
                boolean taken = false;
                try {
                    taken = cluster.closeClientSession(session.id());
                } catch (final RuntimeException ignored) {
                    // counted below
                }
                if (!taken) {
                    refusedCloseFailuresTotal++;
                }
            }
        }
        refusedSessions.clear();
    }

    /**
     * Offer queued frames to every session, stopping per session at the first frame it back-pressures.
     * Refused frames stay queued, in order, for the next drain — that is what replaces the unbounded
     * park the inline path used to do.
     */
    private void drainEgress() {
        if (!isLeader || cluster == null) {
            return;
        }
        refreshSessionsIfNeeded();
        final SessionEgressQueue[] queues = egressQueues;
        for (int i = 0; i < queues.length; i++) {
            queues[i].drainAll();
        }
    }

    /**
     * Rebuild the cached session array when it may have gone stale. The size check is the important
     * part: sessions restored from a snapshot are added by Aeron's {@code ServiceSnapshotLoader}
     * WITHOUT an {@code onSessionOpen} callback, so a registry driven by callbacks alone would never
     * learn about them and those sessions would silently receive no egress. {@code size()} on the
     * session collection is O(1) and allocation-free, unlike its iterator.
     */
    private void refreshSessionsIfNeeded() {
        final Collection<ClientSession> sessions = cluster.clientSessions();
        if (!sessionsDirty && sessions.size() == egressQueues.length) {
            return;
        }
        final SessionEgressQueue[] rebuilt = new SessionEgressQueue[sessions.size()];
        int i = 0;
        for (final ClientSession session : sessions) {
            SessionEgressQueue queue = egressBySessionId.get(session.id());
            if (queue == null || queue.session() != session) {
                if (queue != null) {
                    queue.reset();
                }
                queue = new SessionEgressQueue(session, egressMemory, this::countDiscardClose);
                bindScope(queue);
                egressBySessionId.put(session.id(), queue);
            }
            rebuilt[i++] = queue;
        }
        if (egressBySessionId.size() > rebuilt.length) {
            // Belt and braces: drop queues whose session vanished without an onSessionClose.
            final Iterator<SessionEgressQueue> it = egressBySessionId.values().iterator();
            while (it.hasNext()) {
                final SessionEgressQueue queue = it.next();
                boolean live = false;
                for (int j = 0; j < rebuilt.length; j++) {
                    if (rebuilt[j] == queue) {
                        live = true;
                        break;
                    }
                }
                if (!live) {
                    queue.reset();
                    it.remove();
                }
            }
        }
        egressQueues = rebuilt;
        sessionsDirty = false;
    }

    /**
     * Bind a queue to its session's replicated authority (read only, never written here): the principal (user scope)
     * and the channels its class is entitled to. A session the registry does not hold binds to no user and no channel.
     * Called when a queue is created (its mask then empty: a new leader's queue receives no broadcast until the
     * session registers again) and at every accepted registration, which then sets the registered mask.
     */
    private void bindScope(final SessionEgressQueue queue) {
        final com.openexchange.core.application.engine.session.SessionAuthority a = engine.sessions().get(queue.sessionId());
        if (a == null) {
            queue.bindScope(com.openexchange.cluster.auth.ClusterPrincipal.NONE, 0);
            return;
        }
        queue.bindScope(a.principal(),
                com.openexchange.core.infrastructure.publisher.BroadcastScope.entitledChannels(a.sessionClass()));
    }

    /**
     * Arm the deadline sweep (K3-D): one timer, constant id, {@value #SWEEP_PERIOD_MS} ms ahead or less, leader
     * only, only while the index is non-empty, and only from a callback where scheduling is legal (the
     * same rule as the drain backstop and the liveness tick). Rescheduling the same id is idempotent, so at most one
     * sweep exists cluster-wide; a sweep armed before a snapshot may also be replayed by the consensus module after a
     * restore, which is harmless because the sweep itself is idempotent (one-shot pops).
     */
    private void armSweepIfNeeded() {
        armSweepIfNeeded(sweepPace);
    }

    /** Sooner after a sweep that popped more than {@link #SWEEP_AIM}, later again after one that popped few. */
    private void paceSweeps(final int popped) {
        if (popped > SWEEP_AIM) {
            sweepPace = Math.max(sweepFloor, sweepPace * SWEEP_AIM / popped);
        } else if (popped < SWEEP_AIM / 2) {
            sweepPace = Math.min(sweepPeriod, sweepPace * 2);
        }
    }

    /** @param delay in cluster time; zero when the sweep that just ran left due entries behind (its limit). */
    private void armSweepIfNeeded(final long delay) {
        if (sweepArmed || !isLeader || cluster == null || engine.deadlines().isEmpty() || engine.deadlinesStandStill()) {
            return; // the lift of a hold is a message, and every message comes through here
        }
        final long deadline = applier.clusterTime().plus(cluster.time(), delay);
        idleStrategy.reset();
        while (!cluster.scheduleTimer(termTimerId(SWEEP_TIMER_BASE), deadline)) {
            idleStrategy.idle();
        }
        lastArmedSweepTimerId = termTimerId(SWEEP_TIMER_BASE);
        sweepArmed = true;
    }

    /** True while some session's egress queue still holds frames (the state the drain backstop exists for). */
    private boolean egressPending() {
        final SessionEgressQueue[] queues = egressQueues;
        for (int i = 0; i < queues.length; i++) {
            if (!queues[i].isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Arm the egress drain backstop, {@value #EGRESS_DRAIN_BACKSTOP_MS} ms ahead. Leader only, only while some queue
     * still holds frames after the caller's drain (a back-pressured consumer), and only from a callback where
     * scheduling a timer is legal (Aeron allows it from onSessionMessage / onTimerEvent / onSessionOpen /
     * onSessionClose). Every callback that drains calls this after its drain, so whatever left frames pending arms it;
     * an idle leader never does.
     */
    private void armDrainTimerIfNeeded() {
        if (drainTimerArmed || !isLeader || cluster == null || !egressPending()) {
            return;
        }
        final long deadline = applier.clusterTime().plus(cluster.time(), drainBackstop);
        idleStrategy.reset();
        while (!cluster.scheduleTimer(termTimerId(EGRESS_DRAIN_TIMER_BASE), deadline)) {
            idleStrategy.idle();
        }
        drainTimerArmed = true;
    }

    /**
     * Arm the liveness tick, {@value #LIVENESS_TICK_MS} ms ahead. Leader only, always (that is its job), and only from
     * a callback where scheduling a timer is legal. Re-armed by its own fire, so it runs for the whole term.
     */
    private void armLivenessTimerIfNeeded() {
        if (livenessTimerArmed || !isLeader || cluster == null) {
            return;
        }
        final long deadline = applier.clusterTime().plus(cluster.time(), livenessTick);
        idleStrategy.reset();
        while (!cluster.scheduleTimer(termTimerId(LIVENESS_TIMER_BASE), deadline)) {
            idleStrategy.idle();
        }
        livenessTimerArmed = true;
    }

    /**
     * A monotone service-level total. Each queue reports its discard close here at the
     * moment it closes the session, so the count survives the queue's retirement at onSessionClose (a sum over the live
     * queues fell back to 0 within a duty cycle) and never decreases.
     */
    private long egressDiscardCloses() {
        return discardClosesTotal;
    }

    private void countDiscardClose() {
        discardClosesTotal++;
    }

    /** Sum over live session queues (a closed session's drops leave with its queue). */
    private long egressOversizeDrops() {
        long total = 0L;
        final SessionEgressQueue[] queues = egressQueues;
        for (int i = 0; i < queues.length; i++) {
            total += queues[i].oversizeDrops();
        }
        return total;
    }

    /** Exposed for tests / diagnostics. */
    public CoreEngine engine() {
        return engine;
    }

    /** Exposed for tests / diagnostics: the ingress fence counters live on the demuxer. */
    public CoreSbeDemuxer demuxer() {
        return demuxer;
    }

    /** The log applier this service wraps; package-private for tests and later slices. */
    CoreLogApplier applier() {
        return applier;
    }

    /** How many times the egress drain backstop has fired (only while egress was pending). For tests / diagnostics. */
    public long drainTimerFires() {
        return drainTimerFires;
    }

    /**
     * How many times the liveness tick has fired. Exposed for tests / diagnostics: a chain that stops advancing is
     * the match#25 failure mode, so it is worth being able to assert on it.
     */
    public long livenessTimerFires() {
        return livenessTimerFires;
    }

    /**
     * How many times a RESUMABLE session was closed at its queue ceiling instead of blocking the
     * engine. Exposed for tests / diagnostics: this is the leader-availability decision the failover
     * livelock fix rests on, so it is worth being able to assert on it.
     */
    public long resumableSessionsClosed() {
        return resumableSessionsClosed;
    }
}
