// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.cluster.shadow.ShadowReplay;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.ArchiveException;
import io.aeron.logbuffer.FrameDescriptor;
import org.agrona.BitUtil;
import org.agrona.concurrent.NanoClock;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Test oracle only: the tail reader as it was before it read through the kit's {@code RecordingTail}, kept
 * unchanged apart from its name and its result types (the production ones). It asks the archive for a replay of
 * the last {@code w} bytes for every aligned {@code w}, then for the last term; the archive refuses a start inside
 * a frame and raises each refusal into its error handler, which is why production no longer reads this way.
 */
final class ProbingMoneyJournalTail {

    /** Byte offset of {@code journalSeq} inside every journal message (SBE header 8 + the first field). */
    public static final int JOURNAL_SEQ_OFFSET = MoneyJournalTail.JOURNAL_SEQ_OFFSET;
    /**
     * One journal message: header + JournalSettle (101 in version 2) = 109 bytes, plus the 32-byte data header,
     * aligned. A format constant coupled to the largest journal message: if a future message is larger, no window up to
     * this length fits and the read falls through to the whole-last-term replay below (still correct, slower), so raise
     * it with the codec.
     */
    public static final int MAX_FRAME_LENGTH = 160;

    private record Rec(long id, long start, long stop, int termLength, long firstSeq) {
    }

    private final Aeron aeron;
    private final AeronArchive archive;
    private final NanoClock clock;
    private final String channelFragment;
    private final int streamId;

    public ProbingMoneyJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock) {
        this(aeron, archive, clock, "aeron:ipc", InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
    }

    ProbingMoneyJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                     final String channelFragment, final int streamId) {
        this.aeron = Objects.requireNonNull(aeron, "aeron");
        this.archive = Objects.requireNonNull(archive, "archive");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.channelFragment = Objects.requireNonNull(channelFragment, "channelFragment");
        this.streamId = streamId;
    }

    /** @param timeoutNs the whole read's budget ({@code SHADOW_LOAD_TIMEOUT_MS}) */
    public JournalTail.Result read(final long timeoutNs) {
        final long deadlineNs = clock.nanoTime() + timeoutNs;
        final List<com.openexchange.core.infrastructure.archive.ArchiveJournalSource.Recording> listed =
                JournalRecordings.list(archive, channelFragment, streamId);
        final int all = listed.size();
        final List<Rec> recs = new ArrayList<>();
        for (final JournalRecordings.Part part : JournalRecordings.held(listed, JournalRecordings.MONEY).parts()) {
            recs.add(new Rec(part.recording().recordingId(), part.recording().startPosition(),
                    part.recording().stopPosition(), part.recording().incarnation().termBufferLength(),
                    part.name().firstSeq()));
        }
        long max = -1;
        int read = 0;
        int active = 0;
        long startsAt = 0;
        for (final Rec r : recs) {
            long stop = r.stop();
            if (stop == AeronArchive.NULL_POSITION) {
                try {
                    stop = archive.getRecordingPosition(r.id());
                } catch (final RuntimeException positionFailed) {
                    return new JournalTail.Unknown("recording position of active journal recording " + r.id() + ": "
                            + positionFailed);
                }
                if (stop == AeronArchive.NULL_POSITION) {
                    // stopped between the listing and now: read its descriptor stop position again
                    try {
                        stop = archive.getStopPosition(r.id());
                    } catch (final RuntimeException stopFailed) {
                        return new JournalTail.Unknown("stop position of journal recording " + r.id() + ": " + stopFailed);
                    }
                } else {
                    active++;
                }
            }
            if (stop <= r.start()) {
                startsAt = r.start() == 0 ? r.firstSeq() : 0;
                continue;
            }
            startsAt = 0;
            final long seq;
            try {
                seq = lastSeq(r, stop, deadlineNs);
            } catch (final RuntimeException readFailed) {
                return new JournalTail.Unknown("last message of journal recording " + r.id() + " [" + r.start() + "," + stop
                        + "): " + readFailed);
            }
            if (seq == Long.MIN_VALUE) {
                return new JournalTail.Unknown("no journal message in the last term of recording " + r.id() + " [" + r.start()
                        + "," + stop + ")");
            }
            read++;
            max = Math.max(max, seq);
        }
        if (read == 0) {
            return new JournalTail.NoJournal(all, startsAt);
        }
        return new JournalTail.Known(max, read, active);
    }

    /** The journalSeq of the last message of {@code [r.start, stop)}, or {@code Long.MIN_VALUE} when there is none. */
    private long lastSeq(final Rec r, final long stop, final long deadlineNs) {
        final ShadowReplay replay = new ShadowReplay(aeron, archive, clock);
        for (int w = FrameDescriptor.FRAME_ALIGNMENT; w <= MAX_FRAME_LENGTH; w += FrameDescriptor.FRAME_ALIGNMENT) {
            final long from = stop - w;
            if (from < r.start()) {
                break;
            }
            final long[] seq = {Long.MIN_VALUE};
            final int[] messages = {0};
            final int[] frameLength = {0};
            try {
                replay.readRange(r.id(), from, w, (buffer, offset, length, header) -> {
                    messages[0]++;
                    frameLength[0] = header.frameLength();
                    if (length >= JOURNAL_SEQ_OFFSET + Long.BYTES) {
                        seq[0] = buffer.getLong(offset + JOURNAL_SEQ_OFFSET);
                    }
                }, deadlineNs);
            } catch (final ArchiveException notAFrame) {
                if (notAFrame.errorCode() == ArchiveException.INVALID_POSITION) {
                    continue; // not a frame header: a longer window
                }
                throw notAFrame;
            }
            if (messages[0] == 1 && BitUtil.align(frameLength[0], FrameDescriptor.FRAME_ALIGNMENT) == w
                    && seq[0] != Long.MIN_VALUE) {
                return seq[0];
            }
        }
        // the end is not one message frame (padding at a term end): read the term holding the end, frame aligned
        final long termStart = Math.max(r.start(), (stop - 1) & ~((long)r.termLength() - 1));
        final long[] seq = {Long.MIN_VALUE};
        replay.readRange(r.id(), termStart, stop - termStart, (buffer, offset, length, header) -> {
            if (length >= JOURNAL_SEQ_OFFSET + Long.BYTES) {
                seq[0] = buffer.getLong(offset + JOURNAL_SEQ_OFFSET);
            }
        }, deadlineNs);
        return seq[0];
    }
}
