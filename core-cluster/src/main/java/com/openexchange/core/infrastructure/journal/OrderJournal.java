// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.domain.CoreOrderView;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.OrderJournalSink;
import com.openexchange.core.infrastructure.generated.OrderEventEncoder;
import com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.orderjournal.generated.OrderJournalEventEncoder;
import com.openexchange.core.infrastructure.publisher.OrderEventRecordCodec;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntUnaryOperator;

/**
 * Service-thread half of the order journal: one record per order event into an in-memory SPSC ring, drained by
 * {@link OrderJournalWriterAgent} into a recorded publication on the member's own archive. It shares the money
 * journal's writer ({@link JournalWriterAgent}) and its wait on a full ring ({@link JournalWait}).
 *
 * <p>Lossless: on a full ring the service thread waits, it never sheds, and logs an ERROR line every
 * {@code CORE_ORDER_JOURNAL_STALL_LOG_MS} while it waits. The wait ends when the ring takes the record, or with an
 * {@link org.agrona.concurrent.AgentTerminationException} when the thread is interrupted or the journal is closed (a
 * member that is shutting down must be able to close), or when the writer takes nothing from the full ring for
 * {@link JournalWait#STUCK_LIMIT_MS}, which ends the member. A full ring means the local archive has stalled; the
 * member then stops applying (on a follower it lags; on the leader order entry stops until the archive drains or
 * another member leads), and its readiness reads false through the alarm ({@link #alarmed}).</p>
 *
 * <p>The record: the journal head (journalSeq = eventSeq, epoch = the recorded genesisId, the log position), the
 * OrderEvent body bytes 16..166 written by {@link OrderEventRecordCodec} (the one codec of the broadcast and the replay
 * ring), then liquidity, the ME cause and (journal v2) cumQuoteQty and replaceClientOrderId. Every input is a function
 * of the log, so every member writes the same bytes.</p>
 *
 * <p>Single writer: the sink runs only on the cluster service thread. Counters are volatile for the metrics side.</p>
 */
public final class OrderJournal implements OrderJournalSink {

    /** The journal schema version this class writes. A later version gets a writer of its own over the same ring. */
    public static final int VERSION = 2;

    static {
        if (com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderEncoder.SCHEMA_VERSION != VERSION) {
            throw new ExceptionInInitializerError("the journal codecs are version "
                    + com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderEncoder.SCHEMA_VERSION
                    + ", this writer is version " + VERSION);
        }
    }

    /** The writer of a journal schema version; an unknown version is refused. */
    public OrderJournalSink writer(final int version) {
        if (version != VERSION) {
            throw new IllegalStateException("no order journal writer for schema version " + version);
        }
        return this;
    }

    /** Ring message type id (journal-internal; the SBE header inside the payload is authoritative). */
    public static final int MSG_TYPE_ORDER_EVENT = 1;
    /** Bytes of one journal message: SBE header + the OrderJournalEvent block. */
    public static final int MESSAGE_BYTES = MessageHeaderEncoder.ENCODED_LENGTH + OrderJournalEventEncoder.BLOCK_LENGTH;
    /** Where the OrderEvent body bytes 16..166 start inside the block (after journalSeq, epoch, logPosition). */
    public static final int BODY_COPY_AT = 24;
    /** The first OrderEvent body byte copied (eventSeq and logPosition are the journal's own head fields). */
    public static final int BODY_COPY_FROM = 16;
    /**
     * OrderEvent body bytes 16..166 (orderId .. meReason): the journal v1 body, a literal on purpose. It must not follow
     * the jar's OrderEvent length: a longer OrderEvent would run the copy into the journal fields after it. Every
     * journal field after the copy is written explicitly.
     */
    public static final int BODY_COPY_LENGTH = 151;

    private final OneToOneRingBuffer ringBuffer;
    private final int ringCapacity;
    private final JournalWait writerWait;
    private final JournalStart start = new JournalStart("order journal");
    private final int alarmPct;
    private final long alarmNs;

    private final UnsafeBuffer body = new UnsafeBuffer(ByteBuffer.allocateDirect(OrderEventRecordCodec.RECORD_BYTES));
    private final OrderEventEncoder bodyEncoder = new OrderEventEncoder();
    private final UnsafeBuffer scratch = new UnsafeBuffer(ByteBuffer.allocateDirect(MESSAGE_BYTES));
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final OrderJournalEventEncoder encoder = new OrderJournalEventEncoder();

    /** Test seam only (row controls): rewrites the liquidity byte before it is written. Production: identity. */
    IntUnaryOperator liquidityRewrite = IntUnaryOperator.identity();

    private volatile long appendedSeq;
    private volatile long backpressureEvents;
    private volatile long recordedSeq;
    private volatile long connectFailures;
    private volatile long lagAtSnapshotEvents;
    private volatile long holesTotal;
    private volatile long tailUnreadableTotal;
    private volatile long publicationLosses;
    private final List<String> holes = new ArrayList<>();

    // the alarm windows, sampled from several threads one sample at a time (guarded by sampling)
    private final ReentrantLock sampling = new ReentrantLock();
    private long aboveSinceNs = -1L;
    private long stuckSinceNs = -1L;
    private long stuckAtRecordedSeq = -1L;
    private long lastSampleNs = Long.MIN_VALUE;
    /** Test seam only (the control of the no-progress alarm): the fill bound alone decides. */
    volatile boolean progressAlarmOff;
    /** Test seam only: runs inside a sample, after the condition was read and before the windows are written. */
    Runnable afterObservation;

    public OrderJournal(final OrderJournalSettings settings) {
        this(settings, JournalWait.STUCK_LIMIT_MS);
    }

    /** A journal with a stuck limit of its own (tests). */
    OrderJournal(final OrderJournalSettings settings, final long stuckLimitMs) {
        this.ringCapacity = settings.ringBytes();
        this.ringBuffer = new OneToOneRingBuffer(new UnsafeBuffer(
                ByteBuffer.allocateDirect(ringCapacity + RingBufferDescriptor.TRAILER_LENGTH)));
        this.writerWait = new JournalWait("ORDER JOURNAL", ringBuffer, stuckLimitMs, settings.stallLogMs(),
                () -> ", recorded=" + recordedSeq);
        this.alarmPct = settings.ringAlarmPct();
        this.alarmNs = TimeUnit.MILLISECONDS.toNanos(settings.ringAlarmMs());
    }

    /**
     * What the state this member starts from says: the number of the first record it will append (1 without a snapshot)
     * and its genesis (0: none yet). Service thread, once, after the state is loaded and before the first append. The
     * writer opens no recording before, because a recording's name says where it starts.
     */
    public void startsAt(final long firstJournalSeq, final long genesisId) {
        start.at(firstJournalSeq, genesisId);
    }

    JournalStart start() {
        return start;
    }

    /** The ring the writer agent drains. */
    public OneToOneRingBuffer ringBuffer() {
        return ringBuffer;
    }

    @Override
    public void onOrderEvent(final long journalSeq, final long epoch, final long logPosition, final CoreOrderView order,
                             final EventKind kind, final CoreRejectReason reason, final long lastPrice, final long lastQty,
                             final long tradeId, final long holdRemaining, final long updatedAtUs, final int meReason,
                             final int liquidity, final long meEpoch, final long meJournalSeq, final long meLogPosition,
                             final long meTimestampUs) {
        encode(journalSeq, epoch, logPosition, order, kind, reason, lastPrice, lastQty, tradeId, holdRemaining,
                updatedAtUs, meReason, liquidity, meEpoch, meJournalSeq, meLogPosition, meTimestampUs);
        blockingWrite(journalSeq);
    }

    /** Encode one message into the scratch (package-private: the record tests read it). */
    void encode(final long journalSeq, final long epoch, final long logPosition, final CoreOrderView order,
                final EventKind kind, final CoreRejectReason reason, final long lastPrice, final long lastQty,
                final long tradeId, final long holdRemaining, final long updatedAtUs, final int meReason,
                final int liquidity, final long meEpoch, final long meJournalSeq, final long meLogPosition,
                final long meTimestampUs) {
        bodyEncoder.wrap(body, 0);
        OrderEventRecordCodec.encode(bodyEncoder, journalSeq, logPosition, order, kind, reason, lastPrice, lastQty,
                tradeId, holdRemaining, updatedAtUs, meReason, liquidity);
        encoder.wrapAndApplyHeader(scratch, 0, headerEncoder)
                .journalSeq(journalSeq)
                .epoch(epoch)
                .logPosition(logPosition);
        scratch.putBytes(MessageHeaderEncoder.ENCODED_LENGTH + BODY_COPY_AT, body, BODY_COPY_FROM, BODY_COPY_LENGTH);
        encoder.liquidity((short) (liquidityRewrite.applyAsInt(liquidity) & 0xFF))
                .meEpoch(meEpoch)
                .meJournalSeq(meJournalSeq)
                .meLogPosition(meLogPosition)
                .meTimestampUs(meTimestampUs)
                // v2: written explicitly into the reused scratch, the values the OrderEvent body carries
                .cumQuoteQty(order.cumQuoteQty())
                .replaceClientOrderIdHigh(order.replaceClientOrderIdHigh())
                .replaceClientOrderIdLow(order.replaceClientOrderIdLow());
    }

    /** The last encoded message (header included), {@link #MESSAGE_BYTES} long. */
    UnsafeBuffer scratch() {
        return scratch;
    }

    private void blockingWrite(final long journalSeq) {
        if (ringBuffer.write(MSG_TYPE_ORDER_EVENT, scratch, 0, MESSAGE_BYTES)) {
            appendedSeq = journalSeq;
            return;
        }
        backpressureEvents = backpressureEvents + 1;
        writerWait.write(MSG_TYPE_ORDER_EVENT, scratch, MESSAGE_BYTES, journalSeq);
        appendedSeq = journalSeq;
    }

    /**
     * What ends this member when the writer takes nothing from a full ring for {@link JournalWait#STUCK_LIMIT_MS},
     * given the reason. Set before the service starts.
     */
    public void onStuck(final java.util.function.Consumer<String> exit) {
        writerWait.onStuck(exit);
    }

    /**
     * At a snapshot, service thread: returns once the archive has recorded every record appended so far, with the
     * nanoseconds it took. A writer without progress for {@link JournalWait#STUCK_LIMIT_MS} ends the member instead
     * and this throws.
     */
    public long awaitRecorded() {
        return writerWait.awaitRecorded(appendedSeq);
    }

    /** The writer's side of the waits. */
    JournalWait writerWait() {
        return writerWait;
    }

    /** The series of {@code /metrics} that says how long records have waited for the archive. Any thread. */
    public String recordingMetrics() {
        return writerWait.metrics("core_order_journal_recording_stalled_seconds");
    }

    /** Ends a wait for the writer on the service thread (it leaves with an {@code AgentTerminationException}). */
    public void close() {
        writerWait.close();
    }

    // ------------------------------------------------------------------ readiness alarm (any thread)

    /** Ring bytes in use now. */
    public long ringUsedBytes() {
        return ringBuffer.size();
    }

    /**
     * True when, for {@code CORE_ORDER_JOURNAL_RING_ALARM_MS}, either the ring has stayed above
     * {@code CORE_ORDER_JOURNAL_RING_ALARM_PCT} of its capacity, or records were waiting (appended, not yet recorded by
     * the archive) while the recorded sequence did not move. The second catches a writer that cannot connect, a dead
     * writer and a stalled archive at any flow, long before the ring fills. Each window starts at the first sample in
     * its state and ends at the first one out of it.
     *
     * <p>The probe's call: it takes a sample of its own, waiting for a sample in progress on another thread. Samples
     * are taken one at a time, each reads the condition and writes the windows together, and a sample's time is never
     * earlier than the last one's: a sampler that read the condition clear and then lost the CPU cannot erase a window
     * that matured meanwhile, and a sample stamped late cannot shorten one. Once the alarm reads true it keeps reading
     * true while the condition holds.</p>
     */
    public boolean alarmed(final long nowNs) {
        sampling.lock();
        try {
            return sample(nowNs);
        } finally {
            sampling.unlock();
        }
    }

    /**
     * A sample from the service thread's background work or the writer: opens and closes the windows between probes,
     * and never waits (a sample already in progress on another thread stands for this one).
     */
    public void sampleAlarm(final long nowNs) {
        if (sampling.tryLock()) {
            try {
                sample(nowNs);
            } finally {
                sampling.unlock();
            }
        }
    }

    private boolean sample(final long nowNs) {
        final long now = Math.max(nowNs, lastSampleNs);
        lastSampleNs = now;
        final boolean filled = fillAlarmed(now);
        final boolean stuck = progressAlarmed(now);
        return filled || stuck;
    }

    private boolean fillAlarmed(final long nowNs) {
        final boolean above = ringUsedBytes() * 100L > (long) alarmPct * ringCapacity;
        if (afterObservation != null) {
            afterObservation.run();
        }
        if (!above) {
            aboveSinceNs = -1L;
            return false;
        }
        if (aboveSinceNs < 0) {
            aboveSinceNs = nowNs;
        }
        return nowNs - aboveSinceNs >= alarmNs;
    }

    private boolean progressAlarmed(final long nowNs) {
        final long recorded = recordedSeq;
        final boolean waiting = !progressAlarmOff && appendedSeq > recorded;
        if (afterObservation != null) {
            afterObservation.run();
        }
        if (!waiting) {
            stuckSinceNs = -1L;
            return false;
        }
        if (stuckSinceNs < 0 || stuckAtRecordedSeq != recorded) {
            stuckAtRecordedSeq = recorded;
            stuckSinceNs = nowNs;
        }
        return nowNs - stuckSinceNs >= alarmNs;
    }

    // ------------------------------------------------------------------ restore-side holes

    /** A range (from, to] this member cannot regenerate: declared once per restore that finds it. */
    public synchronized void declareHole(final long fromExclusive, final long toInclusive) {
        holes.add("(" + fromExclusive + "," + toInclusive + "]");
        holesTotal = holesTotal + 1;
    }

    /**
     * A restore whose local tail could not be read: no hole declared and none excluded. Shown as {@code unknown} in the
     * ranges (up to the restored sequence) and counted, so an unreadable tail is never silent.
     */
    public synchronized void declareUnknown(final long restoredSeq) {
        holes.add("unknown(," + restoredSeq + "]");
        tailUnreadableTotal = tailUnreadableTotal + 1;
    }

    public synchronized String holeRanges() {
        return holes.isEmpty() ? "none" : String.join(" ", holes);
    }

    public long tailUnreadableTotal() {
        return tailUnreadableTotal;
    }

    public long publicationLosses() {
        return publicationLosses;
    }

    void publicationLost() {
        publicationLosses = publicationLosses + 1;
    }

    public long holesTotal() {
        return holesTotal;
    }

    // ------------------------------------------------------------------ metrics

    public long appendedSeq() {
        return appendedSeq;
    }

    public long backpressureEvents() {
        return backpressureEvents;
    }

    public long recordedSeq() {
        return recordedSeq;
    }

    void recordedSeq(final long seq) {
        recordedSeq = seq;
    }

    public long connectFailures() {
        return connectFailures;
    }

    void connectFailed() {
        connectFailures = connectFailures + 1;
    }

    /** Called at every snapshot on the service thread: a read of two counters, before {@link #awaitRecorded}. */
    public void sampleLagAtSnapshot() {
        lagAtSnapshotEvents = Math.max(0L, appendedSeq - recordedSeq);
    }

    public long lagAtSnapshotEvents() {
        return lagAtSnapshotEvents;
    }
}
