// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.WireCeiling;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.infrastructure.MoneySchemaLayout;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.SubscribeDecoder;
import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.log.ShadowEngine;
import io.aeron.cluster.codecs.CloseReason;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * The ONE place where the core's replicated state is mutated from log entries. It owns the
 * engine, its demuxer and the snapshot envelope for its whole life and is addressed by cluster session
 * id, never by a {@code ClientSession}, so a live service, a log reader and a shadow apply the same entries through
 * the same code. The live {@link CoreClusteredService} is a thin transport wrapper around one instance.
 *
 * <p><b>Hard rules.</b></p>
 * <ol>
 *   <li>Anything that mutates replicated state is reached through this class, never from a service wrapper.</li>
 *   <li>Inputs come from the log only: cluster session id, timestamp, buffer, frame-end position, principal bytes. No
 *       clock, environment, role or {@code Cluster} reaches the applier.</li>
 *   <li>The applier knows nothing about shadows, stubs or skip windows; callers gate calls in front of it.</li>
 * </ol>
 *
 * <p><b>Position rule.</b> Every entry that reaches the engine stamps
 * {@code engine.setLogPosition(logPosition)} with its frame end BEFORE it touches the engine: a non-Subscribe session
 * message, a sweep TimerEvent (before the sweep), a SessionOpen (before the registry), a SessionClose of a KNOWN id (an
 * unknown close stays a full no-op, stamp included: conformance R5). A well-formed Subscribe and the term event do
 * not stamp. After a restore the owner calls {@link #stampLogPosition} with the image's position, so events emitted
 * before the first replayed frame carry it.</p>
 *
 * <p><b>Refusals.</b> The applier never calls a fail-fast, never logs a FATAL line, never fences and never touches
 * readiness. Any exception out of an entry latches the instance ({@link #failed()}): every later entry throws
 * {@link IllegalStateException} and the owner discards the instance. The one exception is a snapshot candidate the
 * envelope refuses (magic, version, length, CRC32C): nothing was decoded, so the instance stays pristine and a later
 * {@link #restore} may try another candidate.</p>
 *
 * <p>Not thread-safe: the owner's apply thread only. Zero allocation on the message, timer, open (beyond what the
 * session registry allocates) and close paths.</p>
 */
public final class CoreLogApplier implements ShadowEngine {

    public static final int ENGINE_ID_CORE = 1;
    /**
     * Timer ids are {@code BASE + leadershipTermId * TIMER_ID_TERM_STRIDE} ({@link #timerId}). The bases are ordered
     * drain &lt; liveness &lt; sweep &lt; start check and each band runs up to the next base, so an id belongs to the
     * highest base at or below it; the last band ends too, and an id in no band stops the member: a build that does
     * not know a timer cannot apply it. Terms per band ((band end - base) / stride): drain (10^15 - 10^12) / 10^6 = 999 000 000 (terms 0 to
     * 998 999 999); liveness (2 * 10^15 - 10^15) / 10^6 = 1 000 000 000 (terms 0 to 999 999 999); sweep
     * (3 * 10^15 - 2 * 10^15) / 10^6 = 1 000 000 000 (terms 0 to 999 999 999); start check the same. {@link #timerId} refuses a term past its band's end.
     */
    public static final long EGRESS_DRAIN_TIMER_BASE = 1_000_000_000_000L;
    public static final long LIVENESS_TIMER_BASE = 1_000_000_000_000_000L;
    public static final long SWEEP_TIMER_BASE = 2_000_000_000_000_000L;
    public static final long SWEEP_TIMER_END = 3_000_000_000_000_000L;
    /** The leader of a term says that its process ran before it: the check of that term closes at this entry. */
    public static final long START_CHECK_TIMER_BASE = SWEEP_TIMER_END;
    /** The end of the last band; a new timer takes the next 10^15 from here. */
    public static final long START_CHECK_TIMER_END = 4_000_000_000_000_000L;
    public static final long TIMER_ID_TERM_STRIDE = 1_000_000L;
    public static final int TIMER_SWEEP = 1;
    public static final int TIMER_DRAIN = 2;
    public static final int TIMER_LIVENESS = 3;
    public static final int TIMER_START_CHECK = 4;

    /** Its cluster time unit is bound from the log ({@link #bindClusterTime}), never from the environment. */
    private final CoreEngine engine = CoreEngine.unitFromTheLog();
    /** What bound the cluster time: {@code snapshot}, {@code term N event} or the replica's configured unit. */
    private String clusterTimeSource;
    // The demuxer wraps the same engine instance for the life of the applier: restore decodes INTO that instance.
    private final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
    private final SnapshotEnvelope envelope = new SnapshotEnvelope();
    /** Classification only (Subscribe split); never shared with a transport peek. */
    private final MessageHeaderDecoder classifyHeader = new MessageHeaderDecoder();
    private BalanceSnapshotCodec.Decoded lastRestored;
    /** The snapshot layouts this build carries; a test stands in another build's set. */
    private com.openexchange.cluster.SnapshotLayouts<BalanceSnapshotCodec.Layout> layouts = BalanceSnapshotCodec.LAYOUTS;
    /** No {@code on*}, {@code restore} or {@code genesis} call yet: the engine is genesis state. */
    private boolean pristine = true;
    /** An entry threw: the engine is in an unspecified state and this instance must be discarded. */
    private boolean failed;

    /**
     * @param configFailFast the node-local stop when this build cannot follow the recorded config, or cannot judge a
     *                       CoreConfig (exit 78 on a member: no restart fixes it); required
     */
    public CoreLogApplier(final Runnable configFailFast) {
        engine.setConfigFailFast(Objects.requireNonNull(configFailFast, "configFailFast"));
        engine.setEventSink(NoopCoreEventSink.INSTANCE);
    }

    // ---------------------------------------------------------------- node-local wiring, never replicated state

    public void setEventSink(final CoreEventSink sink) {
        engine.setEventSink(Objects.requireNonNull(sink, "sink"));
    }

    /** The egress writers by money schema version; the recorded behaviour's version picks. */
    public void setEventSinks(final java.util.function.IntFunction<? extends CoreEventSink> byVersion) {
        engine.setEventSinks(Objects.requireNonNull(byVersion, "byVersion"));
    }

    /** The money journal writers by schema version. */
    public void setMoneyJournalSinks(final java.util.function.IntFunction<? extends MoneyJournalSink> byVersion) {
        engine.setMoneyJournalSinks(Objects.requireNonNull(byVersion, "byVersion"));
    }

    /** The order journal writers by schema version. */
    public void setOrderJournalSinks(
            final java.util.function.IntFunction<? extends com.openexchange.core.domain.OrderJournalSink> byVersion) {
        engine.setOrderJournalSinks(Objects.requireNonNull(byVersion, "byVersion"));
    }

    public void setMoneyJournalSink(final MoneyJournalSink sink) {
        engine.setMoneyJournalSink(sink);
    }

    /** The order journal port: every order event on every member (node-local transport, decides nothing). */
    public void setOrderJournalSink(final com.openexchange.core.domain.OrderJournalSink sink) {
        engine.setOrderJournalSink(sink);
    }

    /**
     * Does the owner apply entries for the first time? Only then are the session lines logged and the match
     * engine's clock watched; unset, they never are.
     */
    void setLiveLog(final java.util.function.BooleanSupplier live) {
        engine.sessionLog().liveWhen(live);
        engine.orders().matchClock().liveWhen(live);
    }

    /** The node-local listener told after each accepted config command (decides nothing); null installs NONE. */
    public void setConfigAppliedListener(final com.openexchange.core.domain.ConfigAppliedListener listener) {
        engine.setConfigAppliedListener(listener);
    }

    /** Leader-local transport effects of RegisterSession; {@code null} installs {@code TransportHooks.NONE}. */
    public void setTransportHooks(final CoreSbeDemuxer.TransportHooks hooks) {
        demuxer.setTransportHooks(hooks);
    }

    /** Test seam: restore as a build that carries another set of snapshot layouts. */
    void useLayouts(final com.openexchange.cluster.SnapshotLayouts<BalanceSnapshotCodec.Layout> layouts) {
        this.layouts = Objects.requireNonNull(layouts, "layouts");
    }

    com.openexchange.cluster.SnapshotLayouts<BalanceSnapshotCodec.Layout> layouts() {
        return layouts;
    }

    // ---------------------------------------------------------------- cluster time

    /**
     * Binds the unit the log reports ({@code cluster.timeUnit()} after a snapshot load, a term event's unit; the
     * replica's configured unit, which its replay container checks against every term event). Not an entry: it does
     * not end the pristine state. The same unit again is a no-op; another unit, or one that is not a cluster time
     * unit, throws a {@code [CLUSTER-TIME]} text and latches this instance.
     */
    public void bindClusterTime(final TimeUnit reported, final String source) {
        ensureNotFailed();
        try {
            final com.openexchange.cluster.time.ClusterTime time;
            try {
                time = com.openexchange.cluster.time.ClusterTime.of(reported);
            } catch (final IllegalArgumentException unsupported) {
                throw new IllegalStateException("[CLUSTER-TIME] " + unsupported.getMessage() + " (" + source + ")");
            }
            try {
                engine.bindClusterTime(time);
            } catch (final IllegalStateException mismatch) {
                throw new IllegalStateException(mismatch.getMessage() + " (" + source + ")");
            }
            if (clusterTimeSource == null) {
                clusterTimeSource = source;
            }
        } catch (final RuntimeException | Error failure) {
            failed = true;
            throw failure;
        }
    }

    /** The bound cluster time; null before the bind. */
    public com.openexchange.cluster.time.ClusterTime clusterTime() {
        return engine.clusterTime();
    }

    /** What bound the cluster time ({@code snapshot}, {@code term N event}, ...); null before the bind. */
    public String clusterTimeSource() {
        return clusterTimeSource;
    }

    // ---------------------------------------------------------------- the shadow-engine surface

    @Override
    public int engineId() {
        return ENGINE_ID_CORE;
    }

    /** Start from genesis: a fresh engine already is genesis state. Only legal on a pristine instance. */
    @Override
    public void genesis() {
        ensureNotFailed();
        if (!pristine) {
            throw new IllegalStateException("core applier genesis requires a pristine instance");
        }
        pristine = false;
    }

    /**
     * Restore from a reassembled snapshot image: open the kit envelope (magic, version, length, CRC32C), decode the
     * payload into this instance's engine, require it to end exactly where the envelope says, verify the ledger
     * invariants. Only legal on a pristine instance: the codec restores INTO the engine and is additive, so a second
     * restore (or a restore after any apply) would merge two states silently.
     */
    @Override
    public void restore(final DirectBuffer image, final int length) {
        ensureNotFailed();
        if (!pristine) {
            throw new IllegalStateException("core applier restore requires a pristine instance");
        }
        if (length <= 0) {
            throw new IllegalStateException("core snapshot image is empty");
        }
        // A candidate the envelope refuses decoded nothing: the instance stays pristine and retryable.
        final int payloadLength = envelope.open(image, length);
        pristine = false;
        try {
            final BalanceSnapshotCodec.Decoded decoded = BalanceSnapshotCodec.deserialize(
                    layouts, image, SnapshotEnvelope.payloadOffset(), payloadLength, engine);
            if (decoded.bytesConsumed != payloadLength) {
                // The codec read fewer or more bytes than the envelope carried: a mis-framed payload.
                // Refusing to start beats serving a ledger assembled from part of a snapshot.
                throw new IllegalStateException("core snapshot payload length mismatch: envelope=" + payloadLength
                        + " decoded=" + decoded.bytesConsumed + " accounts=" + decoded.accountCount
                        + " holds=" + decoded.holdCount);
            }
            engine.verifyRestoredInvariants();
            lastRestored = decoded;
        } catch (final RuntimeException | Error failure) {
            failed = true;
            throw failure;
        }
    }

    /** The snapshot image: the v4 payload at {@link SnapshotEnvelope#payloadOffset()}, sealed; the image starts at 0. */
    @Override
    public int serialize(final MutableDirectBuffer dst) {
        ensureNotFailed();
        return encode(engine, dst, envelope);
    }

    /**
     * SessionOpen: parse the principal into the session's authority. A clashing id is refused: the container never
     * delivers one (it throws before calling the service), so a caller that does has lost track of its sessions.
     *
     * @param logPosition the entry's frame-end position; stamped before the registry is touched
     */
    @Override
    public void onSessionOpen(final long clusterSessionId, final long logPosition, final long timestamp,
                              final byte[] encodedPrincipal) {
        enter();
        try {
            requireClusterTime("session open");
            if (engine.sessions().get(clusterSessionId) != null) {
                throw new IllegalStateException("clashing open clusterSessionId=" + clusterSessionId);
            }
            // (R0, kit rule): a principal-less SessionOpen is history from before session principals; no row is written. The
            // owner decides what a refusal means (the live service fail-fasts; a reader or a shadow stops).
            com.openexchange.cluster.auth.PrincipalGate.requireClass(encodedPrincipal, "session open",
                    clusterSessionId, logPosition);
            engine.setLogPosition(logPosition);
            engine.sessionLog().opened(engine.sessions().open(clusterSessionId, encodedPrincipal));
        } catch (final RuntimeException | Error failure) {
            failed = true;
            throw failure;
        }
    }

    /**
     * SessionClose: drop the session's authority; the last forwarder or bridge starts the time after which the global gate
     * closes (an unknown id is a full no-op, the position stamp included).
     *
     * @param logPosition the entry's frame-end position; stamped only when the id is known
     */
    @Override
    public void onSessionClose(final long clusterSessionId, final long logPosition, final long timestamp,
                               final CloseReason closeReason) {
        enter();
        try {
            requireClusterTime("session close");
            if (engine.sessions().get(clusterSessionId) != null) {
                engine.setLogPosition(logPosition);
                engine.sessionLog().closed(engine.sessions().get(clusterSessionId), closeReason);
                engine.onSessionClose(clusterSessionId, timestamp);
            }
        } catch (final RuntimeException | Error failure) {
            failed = true;
            throw failure;
        }
    }

    /**
     * A session message. A well-formed Subscribe is a transport concern and changes nothing here (returns false).
     * Anything else stamps the position and is dispatched under the authority of {@code clusterSessionId}
     * (an id unknown to the registry dispatches with no authority:; every logged
     * open now has a class, see {@link #onSessionOpen}).
     *
     * @return false for a well-formed Subscribe, true when the frame went to the engine
     */
    @Override
    public boolean onSessionMessage(final long clusterSessionId, final long logPosition, final long timestamp,
                                    final DirectBuffer buffer, final int offset, final int length) {
        enter();
        try {
            requireClusterTime("session message");
            if (isTransportSubscribe(buffer, offset, length)) {
                return false;
            }
            engine.setLogPosition(logPosition);
            demuxer.dispatch(clusterSessionId, buffer, offset, length, timestamp);
            return true;
        } catch (final RuntimeException | Error failure) {
            failed = true;
            throw failure;
        }
    }

    /**
     * A TimerEvent: the deadline sweep and the end of a leader's own start check are replicated state; the egress drain
     * and the liveness tick change nothing here. An id in no band throws, which stops the member.
     *
     * @param logPosition the entry's frame-end position; stamped before the sweep and the end of a start check; the
     *                    drain and the liveness tick touch nothing here and do not stamp
     * @return {@link #timerKind(long)} of the id
     */
    @Override
    public int onTimerEvent(final long correlationId, final long logPosition, final long timestamp) {
        enter();
        try {
            requireClusterTime("timer event");
            final int kind = timerKind(correlationId);
            if (kind == TIMER_SWEEP) {
                engine.setLogPosition(logPosition);
                engine.sweep(timestamp);
            } else if (kind == TIMER_START_CHECK) {
                engine.setLogPosition(logPosition);
                engine.onOwnStartCheckPassed((correlationId - START_CHECK_TIMER_BASE) / TIMER_ID_TERM_STRIDE, timestamp);
            }
            return kind;
        } catch (final RuntimeException | Error failure) {
            failed = true;
            throw failure;
        }
    }

    /**
     * Binds the cluster time unit the term event reports, or re-checks it against the bound one (a mismatch throws
     * the {@code [CLUSTER-TIME]} text and latches), then records which build leads the term: replicated state that a
     * CoreConfig is judged by, and after the genesis moves the order ids up and opens a start check. An event at or below the last one recorded changes nothing, because a reader restored
     * from an image is handed term events the image already holds. The term id is the owner's (timer ids). Like every {@code on*} entry it ends the pristine state, so a replayer
     * restores or declares genesis before the first term entry.
     */
    @Override
    public void onNewLeadershipTermEvent(final long leadershipTermId, final long logPosition, final long timestamp,
                                         final TimeUnit timeUnit, final int appVersion) {
        enter();
        bindClusterTime(timeUnit, "term " + leadershipTermId + " event");
        engine.onLeadershipTerm(leadershipTermId, logPosition, timestamp, appVersion);
    }

    // ---------------------------------------------------------------- pure classification

    /**
     * True iff the frame is a well-formed Subscribe: a full header, Subscribe's template and schema ids, a header
     * version the demuxer accepts ({@link CoreSbeDemuxer#headerVerdict}: in this jar's range and not above the
     * ceiling, before a CoreConfig the generation's lowest version, the same verdict the demuxer gives every frame), and a declared block of exactly Subscribe's root at that
     * version in a frame of exactly header plus root (no trailing byte). Anything else is an engine frame (a malformed
     * Subscribe, or one above the ceiling, reaches the demuxer, which refuses and counts it).
     */
    public boolean isTransportSubscribe(final DirectBuffer buffer, final int offset, final int length) {
        if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
            return false;
        }
        classifyHeader.wrap(buffer, offset);
        if (classifyHeader.templateId() != SubscribeDecoder.TEMPLATE_ID
                || classifyHeader.schemaId() != SubscribeDecoder.SCHEMA_ID) {
            return false;
        }
        final int version = classifyHeader.version();
        if (CoreSbeDemuxer.headerVerdict(classifyHeader.schemaId(), version, engine.coreConfig().recordedMaxWireVersion(),
                demuxer.maxSupportedVersion()) != WireCeiling.Verdict.ACCEPT) {
            return false;
        }
        final int root = MoneySchemaLayout.blockLength(SubscribeDecoder.TEMPLATE_ID, version);
        return root > 0
                && length == MessageHeaderDecoder.ENCODED_LENGTH + root
                && classifyHeader.blockLength() == root;
    }

    /**
     * The kind of a logged timer.
     *
     * @throws IllegalStateException for an id in no band: another build armed a timer this one does not know
     */
    public static int timerKind(final long correlationId) {
        if (isSweepTimerId(correlationId)) {
            return TIMER_SWEEP;
        }
        if (isLivenessTimerId(correlationId)) {
            return TIMER_LIVENESS;
        }
        if (isDrainTimerId(correlationId)) {
            return TIMER_DRAIN;
        }
        if (isStartCheckTimerId(correlationId)) {
            return TIMER_START_CHECK;
        }
        throw new IllegalStateException("[TIMER-ID] timer id " + correlationId + " is in no band this build knows");
    }

    /**
     * The id of timer kind {@code base} under leadership term {@code term}. Fails closed: a term whose id would leave
     * the kind's band (and so be classified as another kind, or overflow) throws instead of returning that id.
     *
     * @throws IllegalArgumentException for an unknown base or a negative term
     * @throws IllegalStateException    when the term is past the band's last term
     */
    public static long timerId(final long base, final long term) {
        final long bandEnd;
        if (base == EGRESS_DRAIN_TIMER_BASE) {
            bandEnd = LIVENESS_TIMER_BASE;
        } else if (base == LIVENESS_TIMER_BASE) {
            bandEnd = SWEEP_TIMER_BASE;
        } else if (base == SWEEP_TIMER_BASE) {
            bandEnd = SWEEP_TIMER_END;
        } else if (base == START_CHECK_TIMER_BASE) {
            bandEnd = START_CHECK_TIMER_END;
        } else {
            throw new IllegalArgumentException("not a timer base: " + base);
        }
        if (term < 0) {
            throw new IllegalArgumentException("negative leadership term " + term);
        }
        final long lastTerm = (bandEnd - base - 1) / TIMER_ID_TERM_STRIDE;
        if (term > lastTerm) {
            throw new IllegalStateException("[TIMER-ID] leadership term " + term + " is past the last term " + lastTerm
                    + " of the timer band at " + base + ": its id would leave the band; refused");
        }
        return base + term * TIMER_ID_TERM_STRIDE;
    }

    public static boolean isSweepTimerId(final long correlationId) {
        return correlationId >= SWEEP_TIMER_BASE && correlationId < SWEEP_TIMER_END;
    }

    /** Only the ids {@link #timerId} makes: the term is read back from the id, so one between two of them is no band's. */
    public static boolean isStartCheckTimerId(final long correlationId) {
        return correlationId >= START_CHECK_TIMER_BASE && correlationId < START_CHECK_TIMER_END
                && (correlationId - START_CHECK_TIMER_BASE) % TIMER_ID_TERM_STRIDE == 0;
    }

    public static boolean isDrainTimerId(final long correlationId) {
        return correlationId >= EGRESS_DRAIN_TIMER_BASE && correlationId < LIVENESS_TIMER_BASE;
    }

    public static boolean isLivenessTimerId(final long correlationId) {
        return correlationId >= LIVENESS_TIMER_BASE && correlationId < SWEEP_TIMER_BASE;
    }

    // ---------------------------------------------------------------- read access and the static codec path

    /** (R0, ingress frame): a read-only probe of the replicated session table. */
    public boolean holdsSession(final long clusterSessionId) {
        return engine.sessions().get(clusterSessionId) != null;
    }

    public CoreEngine engine() {
        return engine;
    }

    public CoreSbeDemuxer demuxer() {
        return demuxer;
    }

    /** The decode summary of the last successful {@link #restore}; null until one succeeds. */
    public BalanceSnapshotCodec.Decoded lastRestored() {
        return lastRestored;
    }

    /**
     * After a restore (full image or shadow), the engine's position is the image's log position until the
     * first replayed frame: {@code P_cm} on the full path and EQUAL, {@code P_s} on SKIP and TAIL (before the tail),
     * 0 for a virtual genesis. Not an entry: it does not end the pristine state and mutates nothing replicated (the
     * position is not in the snapshot payload). The owner supplies a log-derived value, never a clock.
     */
    void stampLogPosition(final long imagePosition) {
        ensureNotFailed();
        engine.setLogPosition(imagePosition);
    }

    /** True once an entry threw; every later entry refuses. */
    public boolean failed() {
        return failed;
    }

    /** The snapshot image as offered: the v4 payload written at the envelope's payload offset, then sealed. */
    static int encode(final CoreEngine engine, final MutableDirectBuffer dst, final SnapshotEnvelope envelope) {
        final int payloadLength = BalanceSnapshotCodec.serialize(engine, dst, SnapshotEnvelope.payloadOffset());
        return envelope.seal(dst, payloadLength);
    }

    private void ensureNotFailed() {
        if (failed) {
            throw new IllegalStateException("core applier failed; discard the instance");
        }
    }

    /**
     * An entry before the unit is bound: impossible on Aeron (a snapshot load or the term event comes first, F3),
     * refused by name rather than applied with a guessed unit.
     */
    private void requireClusterTime(final String entry) {
        if (engine.clusterTime() == null) {
            throw new IllegalStateException("[CLUSTER-TIME] " + entry + " before the cluster time unit was bound (no"
                    + " snapshot and no term event)");
        }
    }

    private void enter() {
        ensureNotFailed();
        pristine = false;
    }
}
