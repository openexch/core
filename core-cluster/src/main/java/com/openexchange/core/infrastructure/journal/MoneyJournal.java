// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.domain.MoneyJournalSink;
import com.openexchange.core.infrastructure.journal.generated.BoolFlag;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalMarketAddedEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalOpeningBalanceEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleEncoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawEncoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.OneToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;

import java.nio.ByteBuffer;

import java.util.function.LongSupplier;

/**
 * Service-thread half of the money journal: encodes every applied money movement (and the
 * opening-balance epoch) into an in-memory SPSC ring, drained by {@link MoneyJournalWriterAgent}
 * into a recorded publication on the node's own archive.
 *
 * The journal is the external projector's money record: a missing entry is an unrecoverable lost
 * movement for that recording (recovered only by a snapshot-replay regenerating it). It is
 * therefore LOSSLESS BY CONSTRUCTION, mirroring the ME's SettlementJournal: the sink methods run
 * on the deterministic cluster service thread on EVERY replica and BLOCK (wait, loudly) if the
 * ring is full rather than shedding. A full ring means the local archive has stalled; blocking
 * degrades this node to a lagging replica while the other replicas' journals continue. A writer that
 * takes nothing from the full ring any more ends the member ({@link JournalWait}).
 *
 * Single-writer: all sink methods are called only from the cluster service thread. Counters are
 * volatile so the writer/metrics side can read them without tearing.
 */
public final class MoneyJournal implements MoneyJournalSink {

    /** The journal schema version this class writes. A later version gets a writer of its own over the same ring. */
    public static final int VERSION = 3;

    static {
        if (com.openexchange.core.infrastructure.journal.generated.MessageHeaderEncoder.SCHEMA_VERSION != VERSION) {
            throw new ExceptionInInitializerError("the journal codecs are version "
                    + com.openexchange.core.infrastructure.journal.generated.MessageHeaderEncoder.SCHEMA_VERSION
                    + ", this writer is version " + VERSION);
        }
    }

    /** The writer of a journal schema version; an unknown version is refused. */
    public MoneyJournalSink writer(final int version) {
        if (version != VERSION) {
            throw new IllegalStateException("no money journal writer for schema version " + version);
        }
        return this;
    }

    /** Ring message type ids (journal-internal; the SBE header inside the payload is authoritative). */
    public static final int MSG_TYPE_OPENING_BALANCE = 1;
    public static final int MSG_TYPE_DEPOSIT = 2;
    public static final int MSG_TYPE_WITHDRAW = 3;
    public static final int MSG_TYPE_SETTLE = 4;
    public static final int MSG_TYPE_MARKET_ADDED = 5;

    /** Between two "journal stalled" lines while blocked on a full ring. */
    private static final long STALL_LOG_MS = 1_000;

    private final OneToOneRingBuffer ringBuffer;
    private final JournalWait writerWait;
    private final JournalStart start = new JournalStart("money journal");
    private LongSupplier genesis = () -> 0;
    /** The genesis of the records, 0 before the first one of a member that started without any. */
    private volatile long genesisId;

    // Scratch encode buffer: max message = header(8) + JournalSettle block (101) < 128.
    private final UnsafeBuffer scratch = new UnsafeBuffer(ByteBuffer.allocateDirect(128));
    private final MessageHeaderEncoder headerEncoder = new MessageHeaderEncoder();
    private final JournalOpeningBalanceEncoder openingBalanceEncoder = new JournalOpeningBalanceEncoder();
    private final JournalDepositEncoder depositEncoder = new JournalDepositEncoder();
    private final JournalWithdrawEncoder withdrawEncoder = new JournalWithdrawEncoder();
    private final JournalSettleEncoder settleEncoder = new JournalSettleEncoder();
    private final JournalMarketAddedEncoder marketAddedEncoder = new JournalMarketAddedEncoder();

    /** Set by the writer agent once its recorded publication is open (the archive connect succeeded). */
    private volatile boolean writerConnected;
    private volatile long appendedEvents;
    /** Entries that hit a full ring at least once (backpressure EVENTS, not spin iterations). */
    private volatile long backpressureEvents;

    public MoneyJournal(final int ringCapacityBytes) {
        this(ringCapacityBytes, JournalWait.STUCK_LIMIT_MS);
    }

    /** A journal with a stuck limit of its own (tests). */
    MoneyJournal(final int ringCapacityBytes, final long stuckLimitMs) {
        final ByteBuffer byteBuffer =
                ByteBuffer.allocateDirect(ringCapacityBytes + RingBufferDescriptor.TRAILER_LENGTH);
        this.ringBuffer = new OneToOneRingBuffer(new UnsafeBuffer(byteBuffer));
        this.writerWait = new JournalWait("MONEY JOURNAL", ringBuffer, stuckLimitMs, STALL_LOG_MS, () -> "");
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
     * nanoseconds it took; {@code journalSeq} is the last of them. A writer without progress for
     * {@link JournalWait#STUCK_LIMIT_MS} ends the member instead and this throws.
     */
    public long awaitRecorded(final long journalSeq) {
        return writerWait.awaitRecorded(journalSeq);
    }

    /** The writer's side of the waits. */
    JournalWait writerWait() {
        return writerWait;
    }

    /** The series of {@code /metrics} that says how long records have waited for the archive. Any thread. */
    public String recordingMetrics() {
        return writerWait.metrics("core_money_journal_recording_stalled_seconds");
    }

    /** Ends a wait for the writer on the service thread (it leaves with an {@code AgentTerminationException}). */
    public void close() {
        writerWait.close();
    }

    /** Whether the archive lists the recording this journal's writer writes now, for a reader of the tail. Any thread. */
    public com.openexchange.cluster.journal.WriterRecording writerRecording() {
        return writerWait.recording();
    }

    /** Whether the writer agent has connected to the archive and opened its recorded publication. */
    public boolean writerConnected() {
        return writerConnected;
    }

    /**
     * Called by the writer agent, on its own thread: {@code true} right after its recorded publication is open,
     * {@code false} when a connect attempt starts or fails, when the publication turns unusable, and on close, so
     * a reconnect never reports the previous connection.
     */
    void writerConnected(final boolean connected) {
        writerConnected = connected;
    }

    /**
     * What the state this member starts from says: the number of the first record it will append (1 without a snapshot)
     * and its genesis (0: none yet). Service thread, once, after the state is loaded and before the first append. The
     * writer opens no recording before, because a recording's name says where it starts.
     */
    public void startsAt(final long firstJournalSeq, final long genesisId) {
        start.at(firstJournalSeq, genesisId);
        this.genesisId = genesisId;
    }

    JournalStart start() {
        return start;
    }

    /** Where the recorded genesis is read, on the service thread. A money record does not carry it. */
    public void genesis(final LongSupplier genesis) {
        this.genesis = genesis;
    }

    long genesisId() {
        return genesisId;
    }

    /** The ring the {@link MoneyJournalWriterAgent} drains. */
    public OneToOneRingBuffer ringBuffer() {
        return ringBuffer;
    }

    @Override
    public void onOpeningBalance(final long journalSeq, final long userId, final int assetId, final long amount,
                                 final long logPosition) {
        openingBalanceEncoder.wrapAndApplyHeader(scratch, 0, headerEncoder)
                .journalSeq(journalSeq)
                .userId(userId)
                .assetId(assetId)
                .amount(amount)
                .logPosition(logPosition);
        blockingWrite(MSG_TYPE_OPENING_BALANCE,
                MessageHeaderEncoder.ENCODED_LENGTH + openingBalanceEncoder.encodedLength(), journalSeq);
    }

    @Override
    public void onDeposit(final long journalSeq, final long userId, final int assetId, final long amount,
                          final long balanceAfter, final long clusterTimeUs, final long logPosition,
                          final long requestIdHigh, final long requestIdLow) {
        depositEncoder.wrapAndApplyHeader(scratch, 0, headerEncoder)
                .journalSeq(journalSeq)
                .userId(userId)
                .assetId(assetId)
                .amount(amount)
                .balanceAfter(balanceAfter)
                .clusterTimeUs(clusterTimeUs)
                .logPosition(logPosition)
                .requestIdHigh(requestIdHigh)
                .requestIdLow(requestIdLow);
        blockingWrite(MSG_TYPE_DEPOSIT,
                MessageHeaderEncoder.ENCODED_LENGTH + depositEncoder.encodedLength(), journalSeq);
    }

    @Override
    public void onWithdraw(final long journalSeq, final long userId, final int assetId, final long amount,
                           final long balanceAfter, final long clusterTimeUs, final long logPosition,
                           final long requestIdHigh, final long requestIdLow) {
        withdrawEncoder.wrapAndApplyHeader(scratch, 0, headerEncoder)
                .journalSeq(journalSeq)
                .userId(userId)
                .assetId(assetId)
                .amount(amount)
                .balanceAfter(balanceAfter)
                .clusterTimeUs(clusterTimeUs)
                .logPosition(logPosition)
                .requestIdHigh(requestIdHigh)
                .requestIdLow(requestIdLow);
        blockingWrite(MSG_TYPE_WITHDRAW,
                MessageHeaderEncoder.ENCODED_LENGTH + withdrawEncoder.encodedLength(), journalSeq);
    }

    @Override
    public void onSettle(final long journalSeq, final long tradeId, final int marketId,
                         final long price, final long quantity,
                         final long buyerUserId, final long sellerUserId, final boolean takerIsBuy,
                         final long buyerBaseAfter, final long buyerQuoteAfter,
                         final long sellerBaseAfter, final long sellerQuoteAfter, final long clusterTimeUs,
                         final long logPosition) {
        settleEncoder.wrapAndApplyHeader(scratch, 0, headerEncoder)
                .journalSeq(journalSeq)
                .tradeId(tradeId)
                .marketId(marketId)
                .price(price)
                .quantity(quantity)
                .buyerUserId(buyerUserId)
                .sellerUserId(sellerUserId)
                .takerIsBuy(takerIsBuy ? BoolFlag.TRUE : BoolFlag.FALSE)
                .buyerBaseAfter(buyerBaseAfter)
                .buyerQuoteAfter(buyerQuoteAfter)
                .sellerBaseAfter(sellerBaseAfter)
                .sellerQuoteAfter(sellerQuoteAfter)
                .clusterTimeUs(clusterTimeUs)
                .logPosition(logPosition);
        blockingWrite(MSG_TYPE_SETTLE,
                MessageHeaderEncoder.ENCODED_LENGTH + settleEncoder.encodedLength(), journalSeq);
    }

    @Override
    public void onMarketAdded(final long journalSeq, final long clusterTimeUs, final long logPosition, final int marketId,
                              final int baseAssetId, final int quoteAssetId, final int assetCount) {
        marketAddedEncoder.wrapAndApplyHeader(scratch, 0, headerEncoder)
                .journalSeq(journalSeq)
                .clusterTimeUs(clusterTimeUs)
                .logPosition(logPosition)
                .marketId(marketId)
                .baseAssetId(baseAssetId)
                .quoteAssetId(quoteAssetId)
                .assetCount(assetCount);
        blockingWrite(MSG_TYPE_MARKET_ADDED,
                MessageHeaderEncoder.ENCODED_LENGTH + marketAddedEncoder.encodedLength(), journalSeq);
    }

    /** Write to the ring; on a full ring, wait until space frees (block, never shed). */
    private void blockingWrite(final int msgTypeId, final int length, final long journalSeq) {
        if (genesisId == 0) {
            genesisId = genesis.getAsLong(); // before the record: the writer may have to name a recording after it
        }
        if (ringBuffer.write(msgTypeId, scratch, 0, length)) {
            appendedEvents = appendedEvents + 1;
            return;
        }
        backpressureEvents = backpressureEvents + 1;
        writerWait.write(msgTypeId, scratch, length, journalSeq);
        appendedEvents = appendedEvents + 1;
    }

    public long appendedEvents() {
        return appendedEvents;
    }

    public long backpressureEvents() {
        return backpressureEvents;
    }
}
