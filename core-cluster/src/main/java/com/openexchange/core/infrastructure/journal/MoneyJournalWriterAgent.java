// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.infrastructure.Logger;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import io.aeron.archive.client.AeronArchive;
import org.agrona.DirectBuffer;

import java.util.function.Supplier;

/**
 * The {@link JournalWriterAgent} of the {@link MoneyJournal}: the money journal lands as a separate recording next to
 * the consensus log, in the same durable archive dir. "Written" here is a record the publication took; a snapshot and
 * a close wait for the archive to have recorded it.
 *
 * Also the node's money journal counters: volatile
 * getters for scrapers plus a periodic MONEY JOURNAL STATS log line carrying the journalSeq
 * high-water and recorded bytes.
 */
public final class MoneyJournalWriterAgent extends JournalWriterAgent {

    /**
     * How long a close may drain. With the order journal's close drain (2 s by default) before it, a member whose
     * archive no longer answers still ends inside its shutdown bound (4 s on every profile); an archive that answers
     * records a whole ring in a fraction of it.
     */
    static final long CLOSE_DRAIN_MS = 1_000;

    private final MoneyJournal journal;
    private long lastStatsEntries = -1;

    private volatile long writtenEntries;
    private volatile long lastJournalSeq;
    private volatile long connectFailures;
    private volatile long publicationLosses;

    public MoneyJournalWriterAgent(
            final MoneyJournal journal,
            final Supplier<AeronArchive.Context> archiveClientContext,
            final String channel,
            final int streamId) {
        super("Money journal", journal.ringBuffer(), journal.writerWait(), journal.start(),
                JournalRecordings.MONEY, archiveClientContext, channel, streamId, CLOSE_DRAIN_MS);
        this.journal = journal;
    }

    @Override
    void onConnected(final boolean connected) {
        journal.writerConnected(connected);
    }

    @Override
    long onConnectFailed() {
        connectFailures = connectFailures + 1;
        return connectFailures;
    }

    @Override
    long genesisOf(final DirectBuffer buffer, final int index) {
        return journal.genesisId();
    }

    @Override
    void onOffered(final long journalSeq, final long position) {
        lastJournalSeq = journalSeq;
        writtenEntries = writtenEntries + 1;
    }

    @Override
    void onPublicationLost() {
        publicationLosses = publicationLosses + 1;
    }

    @Override
    String unconfirmed() {
        return unconfirmedBytes() + " byte(s)";
    }

    /** Change-gated: the journal's high-water + bytes for operators/scrapers. */
    @Override
    void logStats(final Logger log) {
        final long entries = writtenEntries;
        if (entries != lastStatsEntries) {
            lastStatsEntries = entries;
            log.info("MONEY JOURNAL STATS: journalSeq=%d entries=%d bytes=%d backpressureEvents=%d",
                    lastJournalSeq, entries, journalPosition(), journal.backpressureEvents());
        }
    }

    /** Entries written to the recorded publication since boot. */
    public long writtenEntries() {
        return writtenEntries;
    }

    /** journalSeq high-water written to the recorded publication. */
    public long lastJournalSeq() {
        return lastJournalSeq;
    }

    /** Publications that turned unusable under the writer since boot; it opened a new one each time. */
    public long publicationLosses() {
        return publicationLosses;
    }

    @Override
    public String roleName() {
        return "money-journal-writer";
    }
}
