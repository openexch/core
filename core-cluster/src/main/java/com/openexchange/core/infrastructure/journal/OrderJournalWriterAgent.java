// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.infrastructure.Logger;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import io.aeron.ChannelUri;
import io.aeron.archive.client.AeronArchive;
import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.SystemUtil;

import java.util.function.Supplier;

/**
 * The {@link JournalWriterAgent} of the {@link OrderJournal} (stream {@code ORDER_JOURNAL_STREAM_ID}). "Recorded" here
 * is what the archive holds: the journal's recorded sequence advances when the archive's recording position of this
 * publication passes the record, not when the offer returns. A graceful close drains within
 * {@code CORE_ORDER_JOURNAL_CLOSE_DRAIN_MS}.
 */
public final class OrderJournalWriterAgent extends JournalWriterAgent {

    /** One record's aligned frame: the in-flight bound of the pending table is the term length over this. */
    static final int FRAME_BYTES = 288;

    private final OrderJournal journal;

    // offered, not yet recorded: (publication position after the record, its journalSeq), oldest first
    private final long[] pendingPosition;
    private final long[] pendingSeq;
    private final int pendingMask;
    private long pendingHead;
    private long pendingTail;
    private long lastStatsSeq = -1;

    /** The production constructor: channel, stream and close drain from the settings. */
    public OrderJournalWriterAgent(final OrderJournal journal, final Supplier<AeronArchive.Context> archiveClientContext,
                                   final int streamId, final OrderJournalSettings settings) {
        this(journal, archiveClientContext, streamId, settings.channel(), settings.closeDrainMs());
    }

    /** A writer with the default close drain (tests that build the agent around their own ring). */
    public OrderJournalWriterAgent(final OrderJournal journal, final Supplier<AeronArchive.Context> archiveClientContext,
                                   final String channel, final int streamId, final long idleMaxNsUnused) {
        this(journal, archiveClientContext, streamId, channel, OrderJournalSettings.defaults().closeDrainMs());
    }

    private OrderJournalWriterAgent(final OrderJournal journal, final Supplier<AeronArchive.Context> archiveClientContext,
                                    final int streamId, final String channel, final long closeDrainMs) {
        super("Order journal", journal.ringBuffer(), journal.writerWait(), journal.start(),
                JournalRecordings.ORDER, archiveClientContext, channel, streamId, closeDrainMs);
        this.journal = journal;
        final String term = ChannelUri.parse(channel).get("term-length");
        final long termLength = term == null ? 64 * 1024 * 1024 : SystemUtil.parseSize("term-length", term);
        // a full table only makes the writer wait for the archive, so it is capped (1 MiB of positions)
        final int capacity = BitUtil.findNextPositivePowerOfTwo((int) Math.min(1 << 16, termLength / FRAME_BYTES + DRAIN_LIMIT));
        this.pendingPosition = new long[capacity];
        this.pendingSeq = new long[capacity];
        this.pendingMask = capacity - 1;
    }

    @Override
    void onDutyCycle() {
        journal.sampleAlarm(System.nanoTime());
    }

    @Override
    long onConnectFailed() {
        journal.connectFailed();
        return journal.connectFailures();
    }

    /** False while the table is full: the archive is that far behind, the writer waits for it. */
    @Override
    boolean mayOffer() {
        return pendingTail - pendingHead <= pendingMask;
    }

    @Override
    long genesisOf(final DirectBuffer buffer, final int index) {
        return buffer.getLong(index + OrderJournalTail.EPOCH_OFFSET);
    }

    @Override
    void onOffered(final long journalSeq, final long position) {
        final int at = (int) (pendingTail & pendingMask);
        pendingPosition[at] = position;
        pendingSeq[at] = journalSeq;
        pendingTail++;
    }

    @Override
    void onNotTaken() {
        journal.sampleAlarm(System.nanoTime());
    }

    /** Moves the journal's recorded sequence to the newest record the archive's recording position has passed. */
    @Override
    int onRecordedTo(final long position) {
        long seq = Long.MIN_VALUE;
        while (pendingHead != pendingTail && pendingPosition[(int) (pendingHead & pendingMask)] <= position) {
            seq = pendingSeq[(int) (pendingHead & pendingMask)];
            pendingHead++;
        }
        if (seq == Long.MIN_VALUE) {
            return 0;
        }
        journal.recordedSeq(seq);
        return 1;
    }

    /**
     * Records offered but not yet recorded stay unconfirmed (the recorded sequence does not pass them) and their fate
     * is whatever the old recording holds.
     */
    @Override
    void onPublicationLost() {
        journal.publicationLost();
        pendingHead = pendingTail;
    }

    @Override
    String unconfirmed() {
        return (pendingTail - pendingHead) + " record(s)";
    }

    @Override
    void logStats(final Logger log) {
        final long seq = journal.recordedSeq();
        if (seq != lastStatsSeq) {
            lastStatsSeq = seq;
            log.info("ORDER JOURNAL STATS: recordedSeq=%d bytes=%d backpressureEvents=%d",
                    seq, journalPosition(), journal.backpressureEvents());
        }
    }

    @Override
    public String roleName() {
        return "order-journal-writer";
    }
}
