// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.TailReadBudget;
import com.openexchange.cluster.shadow.ShadowReplay;
import com.openexchange.core.infrastructure.archive.ArchiveJournalSource;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.generated.JournalDepositDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalMarketAddedDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalOpeningBalanceDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalSettleDecoder;
import com.openexchange.core.infrastructure.journal.generated.JournalWithdrawDecoder;
import com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.orderjournal.generated.OrderJournalEventDecoder;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.NanoClock;

import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

/**
 * Finds journal records that this member's own log does not reach.
 *
 * <p>A member applies a log entry only after its own archive has recorded it, and a journal record carries the log
 * position of the entry that made it. So on a member that was stopped or killed no record lies above the end of its log.
 * One that does was made from entries this disk no longer holds, and nothing here says whether the cluster kept them or
 * wrote others in their place.</p>
 *
 * <p>Log positions rise within a recording, so the first such record is searched by terms: few and short replays, and
 * only on a member whose restored state is itself above its log. Never writes, never purges.</p>
 */
public final class JournalBeyondLog {

    /** The records {@code first} to {@code last}; {@code first} was made at {@code firstPosition}. */
    public record Found(long recordingId, long first, long last, long firstPosition) {
    }

    /** The number and the log position of one record. */
    private record Entry(long seq, long logPosition) {
    }

    /** The log position a record carries. */
    private interface LogPosition {
        long of(DirectBuffer buffer, int offset);
    }

    private final Aeron aeron;
    private final AeronArchive archive;
    private final NanoClock clock;
    private final TailReadBudget budget;

    public JournalBeyondLog(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                            final TailReadBudget budget) {
        this.aeron = aeron;
        this.archive = archive;
        this.clock = clock;
        this.budget = budget;
    }

    /**
     * The money journal's records from above {@code logEnd}, up to {@code restoredSeq}; null: none.
     *
     * @throws RuntimeException when that cannot be read in time
     */
    public Found money(final String channelFragment, final int streamId, final long logEnd, final long restoredSeq,
                       final long timeoutNs) {
        return find(JournalRecordings.list(archive, channelFragment, streamId), JournalRecordings.MONEY,
                JournalBeyondLog::moneyLogPosition, logEnd, restoredSeq, timeoutNs);
    }

    /** As above for the order journal of {@code genesisId}. */
    public Found orders(final String channelFragment, final int streamId, final long genesisId, final long logEnd,
                        final long restoredSeq, final long timeoutNs) {
        final List<ArchiveJournalSource.Recording> own = new ArrayList<>(
                JournalRecordings.list(archive, channelFragment, streamId));
        own.removeIf(r -> OrderJournalTail.namesAnotherGenesis(r, genesisId));
        return find(own, JournalRecordings.ORDER, (buffer, offset) -> buffer.getLong(offset
                + MessageHeaderDecoder.ENCODED_LENGTH + OrderJournalEventDecoder.logPositionEncodingOffset(),
                ByteOrder.LITTLE_ENDIAN), logEnd, restoredSeq, timeoutNs);
    }

    private static long moneyLogPosition(final DirectBuffer buffer, final int offset) {
        final int template = buffer.getShort(offset + MessageHeaderDecoder.templateIdEncodingOffset(),
                ByteOrder.LITTLE_ENDIAN) & 0xFFFF;
        final int at = switch (template) {
            case JournalOpeningBalanceDecoder.TEMPLATE_ID -> JournalOpeningBalanceDecoder.logPositionEncodingOffset();
            case JournalDepositDecoder.TEMPLATE_ID -> JournalDepositDecoder.logPositionEncodingOffset();
            case JournalWithdrawDecoder.TEMPLATE_ID -> JournalWithdrawDecoder.logPositionEncodingOffset();
            case JournalSettleDecoder.TEMPLATE_ID -> JournalSettleDecoder.logPositionEncodingOffset();
            case JournalMarketAddedDecoder.TEMPLATE_ID -> JournalMarketAddedDecoder.logPositionEncodingOffset();
            default -> throw new IllegalStateException("money journal record of the unknown template " + template);
        };
        return buffer.getLong(offset + MessageHeaderDecoder.ENCODED_LENGTH + at, ByteOrder.LITTLE_ENDIAN);
    }

    private Found find(final List<ArchiveJournalSource.Recording> recordings, final String prefix,
                       final LogPosition logPosition, final long logEnd, final long restoredSeq, final long timeoutNs) {
        final long deadlineNs = clock.nanoTime() + timeoutNs;
        final JournalRecordings.Chain chain = JournalRecordings.held(recordings, prefix);
        if (chain.refused() != null) {
            throw new IllegalStateException(chain.refused());
        }
        Found found = null;
        for (final JournalRecordings.Part part : chain.parts()) {
            final ArchiveJournalSource.Recording r = part.recording();
            long stop = r.stopPosition();
            if (stop == AeronArchive.NULL_POSITION && (stop = archive.getRecordingPosition(r.recordingId()))
                    == AeronArchive.NULL_POSITION) {
                stop = archive.getStopPosition(r.recordingId());
            }
            final long until = Math.min(part.endSeq() - 1, restoredSeq);
            if (stop <= r.startPosition() || part.name().firstSeq() > until) {
                continue; // nothing in it, or nothing of it counts below the restored state
            }
            final int term = r.incarnation().termBufferLength();
            final Entry first = firstAbove(r.recordingId(), r.startPosition(), stop, term, logPosition, logEnd, deadlineNs);
            if (first == null || first.seq() > until) {
                continue;
            }
            final long last = Math.min(lastSeq(r.recordingId(), Math.max(r.startPosition(), (stop - 1) & -(long)term), stop,
                    deadlineNs), until);
            found = found == null ? new Found(r.recordingId(), first.seq(), last, first.logPosition())
                    : new Found(found.recordingId(), found.first(), Math.max(found.last(), last), found.firstPosition());
        }
        return found;
    }

    /** The first record of {@code [start, stop)} whose log position is above {@code logEnd}; null: none. */
    private Entry firstAbove(final long recordingId, final long start, final long stop, final int term,
                             final LogPosition logPosition, final long logEnd, final long deadlineNs) {
        // the last term whose first record is not above the end of the log holds the first one that is, or the next
        // term begins with it
        long low = start / term;
        long high = (stop - 1) / term;
        while (low < high) {
            final long middle = (low + high + 1) >>> 1;
            final Entry e = first(recordingId, middle * term, Math.min(stop, (middle + 1) * term), logPosition, Long.MIN_VALUE, deadlineNs);
            if (e != null && e.logPosition() <= logEnd) {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        final Entry inTerm = first(recordingId, Math.max(start, low * term), Math.min(stop, (low + 1) * term), logPosition,
                logEnd, deadlineNs);
        return inTerm != null || (low + 1) * term >= stop ? inTerm
                : first(recordingId, (low + 1) * term, Math.min(stop, (low + 2) * term), logPosition, logEnd, deadlineNs);
    }

    /** The first record of {@code [from, to)}, at most one term, whose log position is above {@code above}; null: none. */
    private Entry first(final long recordingId, final long from, final long to, final LogPosition logPosition,
                        final long above, final long deadlineNs) {
        final Entry[] first = {null};
        budget.acquireOrThrow(to - from, deadlineNs);
        new ShadowReplay(aeron, archive, clock).readAll(recordingId, from, to, (buffer, offset, length, header) -> {
            if (first[0] == null) {
                final long position = logPosition.of(buffer, offset);
                if (position > above) {
                    first[0] = new Entry(buffer.getLong(offset + MoneyJournalTail.JOURNAL_SEQ_OFFSET,
                            ByteOrder.LITTLE_ENDIAN), position);
                }
            }
        }, () -> first[0] != null, deadlineNs);
        return first[0];
    }

    private long lastSeq(final long recordingId, final long from, final long stop, final long deadlineNs) {
        final long[] last = {-1};
        budget.acquireOrThrow(stop - from, deadlineNs);
        new ShadowReplay(aeron, archive, clock).readAll(recordingId, from, stop, (buffer, offset, length, header) ->
                last[0] = buffer.getLong(offset + MoneyJournalTail.JOURNAL_SEQ_OFFSET, ByteOrder.LITTLE_ENDIAN), deadlineNs);
        if (last[0] < 0) {
            throw new IllegalStateException("no journal record in the last term of recording " + recordingId);
        }
        return last[0];
    }
}
