// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.metrics;

import com.openexchange.core.infrastructure.generated.ExchangeHoldStateDecoder;
import java.math.BigDecimal;

/**
 * Hot-path-safe metrics state for a core cluster node: the per-message cost of the
 * service thread, split into the deterministic apply ({@code demuxer.dispatch}) and the egress
 * drain that follows it, plus the last snapshot's size and timings.
 *
 * <p>Same shape as the matching engine's {@code NodeMetrics} (match#33): every record/stamp method
 * is called ONLY on the cluster service thread and writes plain fields (no volatiles, no
 * allocation, no locks on the per-command path). Cross-thread visibility for the /metrics scraper is
 * the piggyback pattern: the service thread bumps the volatile {@link #publish()} sequence (every
 * {@value #PUBLISH_EVERY} messages, from the drain backstop and from the liveness tick), and the scraper reads
 * {@link #acquire()} FIRST, which makes every plain write that happened before the corresponding
 * publish visible.</p>
 *
 * <p>Buckets are a 1-2-5 ladder from 250 ns to 10 s, so the thresholds (5 us, 50 us, 1 ms)
 * fall on exact bucket boundaries instead of inside a power-of-two bin. The exact maximum is kept
 * as well: a histogram bin says "somewhere under 2 ms", the leader's worst cycle wants a number.</p>
 *
 * <p>Sampling: {@code CORE_APPLY_SAMPLE_SHIFT} (env) or {@code core.apply.sample.shift}
 * (property) records 1 in 2^shift messages; the default 0 records every message. The ledger's
 * per-command work is microseconds, two {@code System.nanoTime()} calls are tens of nanoseconds,
 * so the default is exact and the knob exists for the day it is not. The effective value is
 * exported as {@code core_apply_sample_shift}.</p>
 *
 * <p>Snapshot identity: the last snapshot's log position, state hash and feed cursor are ONE immutable
 * {@link SnapshotIdentity} behind one volatile reference, replaced whole on every stamp. A scraper
 * that reads it once renders a triple some snapshot really had; plain fields could pair an old
 * position with a new hash (a false divergence for one scrape) or with a newer feed cursor (a match
 * journal pruned past what the snapshot at that position holds). The holder is allocated
 * once per snapshot taken or restored, never on the per-command path.</p>
 */
public final class CoreNodeMetrics {

    /** Upper bounds in nanoseconds; the last bucket is +Inf. */
    static final long[] BUCKET_UPPER_NS = {
            250L, 500L, 1_000L, 2_000L, 5_000L, 10_000L, 20_000L, 50_000L, 100_000L, 200_000L, 500_000L,
            1_000_000L, 2_000_000L, 5_000_000L, 10_000_000L, 20_000_000L, 50_000_000L, 100_000_000L,
            200_000_000L, 500_000_000L, 1_000_000_000L, 2_000_000_000L, 5_000_000_000L, 10_000_000_000L,
    };
    static final int BUCKETS = BUCKET_UPPER_NS.length + 1;
    /** Prometheus {@code le} labels, plain decimal seconds (no exponent notation). */
    static final String[] BUCKET_LE = new String[BUCKET_UPPER_NS.length];
    static {
        for (int i = 0; i < BUCKET_UPPER_NS.length; i++) {
            BUCKET_LE[i] = BigDecimal.valueOf(BUCKET_UPPER_NS[i]).movePointLeft(9)
                    .stripTrailingZeros().toPlainString();
        }
    }
    /** The money schema's highest message; a test compares it with the schema file. */
    static final int HIGHEST_TEMPLATE_ID = ExchangeHoldStateDecoder.TEMPLATE_ID;
    /** The slot of a frame with no id of the schema's range; its label is {@code other}, never a number. */
    static final int OTHER_SLOT = HIGHEST_TEMPLATE_ID + 1;
    /** One slot per templateId, and {@link #OTHER_SLOT}. */
    static final int TEMPLATE_SLOTS = OTHER_SLOT + 1;
    static final int PUBLISH_EVERY = 64;

    /** {@link SnapshotIdentity#stateHash()} when no hash is known: before any snapshot, or a stub. */
    public static final long UNKNOWN_HASH = -1L;

    /** {@link SnapshotIdentity#feedCursor()} when the image carries no feed cursor: before any snapshot, or a stub. */
    public static final long UNKNOWN_FEED_CURSOR = -1L;
    /** {@link SnapshotIdentity#feedEpoch()} when no bound ME epoch is known: no image, a stub, or an unbound feed. */
    public static final long UNKNOWN_FEED_EPOCH = -1L;

    /**
     * The log position of the last snapshot this node took or restored from, the CRC32C of that
     * snapshot's payload as an unsigned 32-bit value ({@link #UNKNOWN_HASH} when none is known), and
     * the feed cursor ({@code FeedState.lastAppliedJournalSeq}) that image holds
     * ({@link #UNKNOWN_FEED_CURSOR} when none is known) with the ME epoch the feed was bound to in that image
     * ({@link #UNKNOWN_FEED_EPOCH} when none is known or the feed was unbound): a cursor counts only within its
     * epoch. Hash, cursor and epoch are functions of the replicated state at that position only, so every
     * healthy member reports the same values. Telemetry: it decides nothing in the core.
     */
    public record SnapshotIdentity(long logPosition, long stateHash, long feedCursor, long feedEpoch) {
        static final SnapshotIdentity NONE = new SnapshotIdentity(-1L, UNKNOWN_HASH, UNKNOWN_FEED_CURSOR,
                UNKNOWN_FEED_EPOCH);

        public boolean hasHash() {
            return stateHash >= 0;
        }
    }

    /** One single-writer latency distribution: cumulative-free buckets, sum, count, exact max. */
    public static final class Histogram {
        private final long[] buckets = new long[BUCKETS];
        private long sumNanos;
        private long count;
        private long maxNanos;

        void record(final long nanos) {
            int i = 0;
            while (i < BUCKET_UPPER_NS.length && nanos > BUCKET_UPPER_NS[i]) {
                i++;
            }
            buckets[i]++;
            sumNanos += nanos;
            count++;
            if (nanos > maxNanos) {
                maxNanos = nanos;
            }
        }

        public long bucketCount(final int idx) {
            return buckets[idx];
        }

        public long sumNanos() {
            return sumNanos;
        }

        public long count() {
            return count;
        }

        public long maxNanos() {
            return maxNanos;
        }
    }

    private final int sampleShift;
    private final int sampleMask;
    private int sampleTick;
    private long messagesSeen;

    // Written only on the service thread.
    private final Histogram dispatch = new Histogram();
    private final Histogram drain = new Histogram();
    private final Histogram timerDrain = new Histogram();
    private final long[] templateCount = new long[TEMPLATE_SLOTS];
    private final long[] templateSumNanos = new long[TEMPLATE_SLOTS];
    private final long[] templateMaxNanos = new long[TEMPLATE_SLOTS];
    private long lastLogPosition = -1;
    private long lastSnapshotMs;
    private long lastSnapshotBytes = -1;
    private long lastSnapshotChunks = -1;
    private long lastSnapshotSerializeNanos = -1;
    private long lastSnapshotOfferNanos = -1;
    private long lastSnapshotRecordNanos = -1;
    private long lastSnapshotJournalWaitNanos = -1;
    private long maxSnapshotJournalWaitNanos = -1;
    // Written on the service thread, read by the scraper without acquire(): the pair is one reference.
    private volatile SnapshotIdentity snapshotIdentity = SnapshotIdentity.NONE;

    /**
     * The role this node holds and the wall clock (epoch ms) at which it took it, as one pair. Every election ends the
     * log session, and the service returns to FOLLOWER with it, so on the leader the time is the start of its current
     * leadership, a leader elected again included.
     */
    private record RoleStamp(int role, long sinceMs) { }

    // Rare writes (role change / startup): volatile is fine here.
    private volatile RoleStamp role = new RoleStamp(-1, -1L);
    private volatile int memberId = -1;

    private volatile long published;

    public CoreNodeMetrics() {
        this(sampleShiftFromEnv());
    }

    CoreNodeMetrics(final int sampleShift) {
        if (sampleShift < 0 || sampleShift > 16) {
            throw new IllegalArgumentException("sample shift must be 0..16, got " + sampleShift);
        }
        this.sampleShift = sampleShift;
        this.sampleMask = (1 << sampleShift) - 1;
    }

    private static int sampleShiftFromEnv() {
        final String env = System.getenv("CORE_APPLY_SAMPLE_SHIFT");
        final String raw = env != null && !env.isEmpty() ? env : System.getProperty("core.apply.sample.shift", "0");
        try {
            return Integer.parseInt(raw.trim());
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException("CORE_APPLY_SAMPLE_SHIFT / core.apply.sample.shift must be an "
                    + "integer 0..16, got '" + raw + "'", e);
        }
    }

    // ---- service-thread writes ----

    /** Whether the next message should be timed (call before the first nanoTime). */
    public boolean shouldSample() {
        return (sampleTick++ & sampleMask) == 0;
    }

    /**
     * One ingress message: apply cost by templateId and the drain that followed. Bumps the publish
     * sequence every {@value #PUBLISH_EVERY} messages so follower nodes (which never run the drain
     * timer) still become visible to the scraper.
     */
    public void recordMessage(final int templateId, final long dispatchNanos, final long drainNanos,
                              final long logPosition) {
        dispatch.record(dispatchNanos);
        drain.record(drainNanos);
        final int slot = templateId >= 0 && templateId <= HIGHEST_TEMPLATE_ID ? templateId : OTHER_SLOT;
        templateCount[slot]++;
        templateSumNanos[slot] += dispatchNanos;
        if (dispatchNanos > templateMaxNanos[slot]) {
            templateMaxNanos[slot] = dispatchNanos;
        }
        lastLogPosition = logPosition;
        if ((++messagesSeen & (PUBLISH_EVERY - 1)) == 0) {
            publish();
        }
    }

    /** The egress drain backstop fired (only while egress is pending): how long its drain took. Publishes. */
    public void recordTimerDrain(final long drainNanos) {
        timerDrain.record(drainNanos);
        publish();
    }

    /** How long the service thread waited at a snapshot until the archive had recorded every journal record. */
    public void stampSnapshotJournalWait(final long waitNanos) {
        lastSnapshotJournalWaitNanos = waitNanos;
        maxSnapshotJournalWaitNanos = Math.max(maxSnapshotJournalWaitNanos, waitNanos);
        publish();
    }

    /**
     * A snapshot this node took. {@code stateHash} is the payload CRC32C of a full image, or
     * {@link #UNKNOWN_HASH} for a stub (it carries no state); {@code feedCursor} is the feed cursor
     * the full image was serialized with, or {@link #UNKNOWN_FEED_CURSOR} for a stub; {@code feedEpoch}
     * the ME epoch bound in that image (0 or negative = unbound or unknown, reported as {@link #UNKNOWN_FEED_EPOCH}).
     */
    public void stampSnapshot(final long epochMs, final long bytes, final long chunks, final long serializeNanos,
                              final long offerNanos, final long recordNanos, final long logPosition,
                              final long stateHash, final long feedCursor, final long feedEpoch) {
        lastSnapshotMs = epochMs;
        lastSnapshotBytes = bytes;
        lastSnapshotChunks = chunks;
        lastSnapshotSerializeNanos = serializeNanos;
        lastSnapshotOfferNanos = offerNanos;
        lastSnapshotRecordNanos = recordNanos;
        snapshotIdentity = identity(logPosition, stateHash, feedCursor, feedEpoch);
        publish();
    }

    /**
     * The full image this node restored from at start: its log position, payload CRC32C, and the feed
     * cursor and bound ME epoch it held. Only the identity moves; the age, size and timings stay those of a snapshot this
     * node took (-1 = never).
     */
    public void stampRestoredSnapshot(final long logPosition, final long stateHash, final long feedCursor,
                                      final long feedEpoch) {
        snapshotIdentity = identity(logPosition, stateHash, feedCursor, feedEpoch);
        publish();
    }

    private static SnapshotIdentity identity(final long logPosition, final long stateHash, final long feedCursor,
                                             final long feedEpoch) {
        return new SnapshotIdentity(logPosition, stateHash < 0 ? UNKNOWN_HASH : stateHash,
                feedCursor < 0 ? UNKNOWN_FEED_CURSOR : feedCursor, feedEpoch <= 0 ? UNKNOWN_FEED_EPOCH : feedEpoch);
    }

    /** Service thread, at start and on each role change; a repeated role keeps its time. */
    public void setRole(final int roleCode) {
        setRole(roleCode, System.currentTimeMillis());
    }

    void setRole(final int roleCode, final long nowMs) {
        if (roleCode != role.role()) {
            role = new RoleStamp(roleCode, nowMs);
        }
    }

    public void setMemberId(final int memberId) {
        this.memberId = memberId;
    }

    /** Service thread: publish plain writes to scraper threads. */
    public void publish() {
        published++;
    }

    // ---- scraper-side reads (after acquire()) ----

    /** Scraper thread: MUST be called before reading any getter below. */
    public long acquire() {
        return published;
    }

    public int sampleShift() {
        return sampleShift;
    }

    public Histogram dispatch() {
        return dispatch;
    }

    public Histogram drain() {
        return drain;
    }

    public Histogram timerDrain() {
        return timerDrain;
    }

    public long templateCount(final int slot) {
        return templateCount[slot];
    }

    public long templateSumNanos(final int slot) {
        return templateSumNanos[slot];
    }

    public long templateMaxNanos(final int slot) {
        return templateMaxNanos[slot];
    }

    public long lastLogPosition() {
        return lastLogPosition;
    }

    public long lastSnapshotMs() {
        return lastSnapshotMs;
    }

    public long lastSnapshotBytes() {
        return lastSnapshotBytes;
    }

    public long lastSnapshotChunks() {
        return lastSnapshotChunks;
    }

    public long lastSnapshotSerializeNanos() {
        return lastSnapshotSerializeNanos;
    }

    public long lastSnapshotOfferNanos() {
        return lastSnapshotOfferNanos;
    }

    public long lastSnapshotRecordNanos() {
        return lastSnapshotRecordNanos;
    }

    public long lastSnapshotJournalWaitNanos() {
        return lastSnapshotJournalWaitNanos;
    }

    public long maxSnapshotJournalWaitNanos() {
        return maxSnapshotJournalWaitNanos;
    }

    /** The last snapshot's position and hash as one pair; read it once per render. */
    public SnapshotIdentity snapshotIdentity() {
        return snapshotIdentity;
    }

    public long lastSnapshotLogPosition() {
        return snapshotIdentity.logPosition();
    }

    public int role() {
        return role.role();
    }

    /** Wall clock (epoch ms) at which this node took its present role; -1 before the first. */
    public long roleSinceMs() {
        return role.sinceMs();
    }

    public int memberId() {
        return memberId;
    }
}
