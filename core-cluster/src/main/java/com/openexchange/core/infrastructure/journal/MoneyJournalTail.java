// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.TailReadBudget;
import com.openexchange.cluster.journal.JournalTail;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.ArchiveJournalSource;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.cluster.shadow.ShadowReplay;
import io.aeron.Aeron;
import io.aeron.archive.client.AeronArchive;
import com.openexchange.cluster.journal.RecordingTail;
import org.agrona.concurrent.NanoClock;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The largest {@code journalSeq} THIS node's archive holds in its money-journal recordings, the
 * {@code localJournalDurableSeq} of the skip-safe rule (8.1). Bounded and read only: it lists every recording on
 * {@link InfrastructureConstants#MONEY_JOURNAL_STREAM_ID} over IPC, reads the LAST message of each with a positive
 * length through a session-scoped replay (the replay discipline, join and end positions checked) and answers the
 * {@code max} over them. What a newer recording replaced does not count: this member wrote those numbers again after it
 * lost the end of its log ({@link JournalRecordings}). A recording that does not say where it starts is {@code Unknown}. A
 * recording still ACTIVE (no stop position yet: a writer not yet stopped, or this process's own writer) is read to
 * its current recorded position and counted. Never writes, never purges.
 *
 * <p>The last message of a recording is read by the kit's {@link RecordingTail}: a replay that starts at the
 * recording's start or at the base of the term that holds its end (both the start of a frame), or just after the last
 * message this reader's {@code RecordingTail} already delivered from that recording. The archive is never asked for a
 * start inside a frame, which it would refuse and raise into the node's error log. A journal message is one small SBE
 * message (header + one block, at most 128 bytes, {@code MoneyJournal}'s scratch buffer) in one frame of at most
 * {@value #MAX_FRAME_LENGTH} aligned bytes, with {@code journalSeq} at {@link #JOURNAL_SEQ_OFFSET}
 * ({@code MoneyJournalWriterAgent}); a message too short to carry one does not count, and the tail is then the last
 * one before it in that term. A last term with no message is {@code Unknown}: SKIP is then not taken (the safe
 * direction).</p>
 *
 * <p>Cost: a reader with a new {@code RecordingTail} (the default constructor: a restore, read once) replays up to
 * one term of every recording. A caller that reads periodically keeps one {@link #newTail()} and passes it to every
 * reader it builds: a later read then replays only what was recorded since, and nothing for a recording whose end
 * did not move. What the {@code RecordingTail} remembers changes how many bytes are replayed, never the answer. Each
 * replay first takes its bytes from the process's {@link TailReadBudget} and waits for room when the window is used
 * up, so many first looks cannot fill the media driver's directory at once; a read whose deadline passes while it
 * waits answers {@link Unknown}, and what it already read stays in the {@code RecordingTail} for the next read.</p>
 *
 * <p>Answers: {@link Known} (seq, recordings read, active ones), {@link NoJournal} (no recording, or none with bytes:
 * skip-safe only when the shadow says journaling is off), {@link Unknown} (an archive or replay failure, or a deadline:
 * SKIP is not taken, counted by the caller). One owner thread per call, and one owner thread for a shared
 * {@code RecordingTail}; the replays are serial.</p>
 */
public final class MoneyJournalTail implements JournalTail {

    /** Byte offset of {@code journalSeq} inside every journal message (SBE header 8 + the first field). */
    public static final int JOURNAL_SEQ_OFFSET = 8;
    /**
     * One journal message: header + JournalSettle (101 in version 2) = 109 bytes, plus the 32-byte data header,
     * aligned. A format constant coupled to the largest journal message (the retention profile reads it); the tail
     * read does not depend on it. Raise it with the codec.
     */
    public static final int MAX_FRAME_LENGTH = 160;

    /** The numbers {@code first} to {@code last}, both included. */
    public record Range(long first, long last) {
        public long count() {
            return last - first + 1;
        }

        @Override
        public String toString() {
            return first + "-" + last;
        }
    }

    /**
     * What the retained journal holds: its oldest and newest number and every range between them that is in no
     * recording. {@code oldest} is 0 when it holds no record.
     */
    public record Holes(long oldest, long newest, List<Range> missing) {
    }

    /** A recording and the first number it no longer speaks for ({@link JournalRecordings}). */
    private record Rec(long id, long start, long stop, int termLength, long endSeq) {
        static Rec of(final JournalRecordings.Part part) {
            final ArchiveJournalSource.Recording r = part.recording();
            return new Rec(r.recordingId(), r.startPosition(), r.stopPosition(), r.incarnation().termBufferLength(),
                    part.endSeq());
        }
    }

    private final Aeron aeron;
    private final AeronArchive archive;
    private final NanoClock clock;
    private final String channelFragment;
    private final int streamId;
    private final RecordingTail<Long> tail;
    private final TailReadBudget budget;
    /** Recordings the last {@link #read} answered (their last message read), whether the read ended Known or not. */
    private int answered;

    /**
     * A reader that remembers nothing (every read looks at each recording for the first time) and is not held to a
     * replay budget: for tests and tools. A member's readers pass the process's {@link TailReadBudget}.
     */
    public MoneyJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock) {
        this(aeron, archive, clock, newTail(), TailReadBudget.unbounded());
    }

    /**
     * @param tail   what earlier reads of this archive's journal recordings delivered ({@link #newTail()}), kept by a
     *               caller that reads more than once; owned by one thread
     * @param budget the bytes this process's tail readers may replay per window; a read waits for room before each
     *               replay, within its own deadline
     */
    public MoneyJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                            final RecordingTail<Long> tail, final TailReadBudget budget) {
        this(aeron, archive, clock, "aeron:ipc", InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, tail, budget);
    }

    /** The {@code journalSeq} of every message long enough to carry one; a shorter message does not count. */
    public static RecordingTail<Long> newTail() {
        return new RecordingTail<>((buffer, offset, length, header) ->
                length >= JOURNAL_SEQ_OFFSET + Long.BYTES ? buffer.getLong(offset + JOURNAL_SEQ_OFFSET) : null);
    }

    /** A member's memory of the money journal's tail: {@link #newTail()} over several reads. */
    public static JournalTail.Memory memory() {
        final RecordingTail<Long> tail = newTail();
        return new JournalTail.Memory() {
            @Override
            public JournalTail reader(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                                      final TailReadBudget budget) {
                return new MoneyJournalTail(aeron, archive, clock, tail, budget);
            }

            @Override
            public long replayBytes() {
                return tail.replayBytes();
            }
        };
    }

    MoneyJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                     final String channelFragment, final int streamId, final RecordingTail<Long> tail) {
        this(aeron, archive, clock, channelFragment, streamId, tail, TailReadBudget.unbounded());
    }

    MoneyJournalTail(final Aeron aeron, final AeronArchive archive, final NanoClock clock,
                     final String channelFragment, final int streamId, final RecordingTail<Long> tail,
                     final TailReadBudget budget) {
        this.tail = Objects.requireNonNull(tail, "tail");
        this.budget = Objects.requireNonNull(budget, "budget");
        this.aeron = Objects.requireNonNull(aeron, "aeron");
        this.archive = Objects.requireNonNull(archive, "archive");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.channelFragment = Objects.requireNonNull(channelFragment, "channelFragment");
        this.streamId = streamId;
    }

    /** @param timeoutNs the whole read's budget ({@code SHADOW_LOAD_TIMEOUT_MS}) */
    @Override
    public Result read(final long timeoutNs) {
        final long deadlineNs = clock.nanoTime() + timeoutNs;
        answered = 0;
        final List<ArchiveJournalSource.Recording> listed;
        try {
            listed = JournalRecordings.list(archive, channelFragment, streamId);
        } catch (final RuntimeException listFailed) {
            return new Unknown("listing journal recordings failed: " + listFailed);
        }
        // recordings the archive no longer lists (purged whole) are forgotten; recording ids are never reused
        tail.retain(id -> {
            for (final ArchiveJournalSource.Recording r : listed) {
                if (r.recordingId() == id) {
                    return true;
                }
            }
            return false;
        });
        final JournalRecordings.Chain chain = JournalRecordings.held(listed, JournalRecordings.MONEY);
        if (chain.refused() != null) {
            return new Unknown(chain.refused());
        }
        long max = -1;
        int read = 0;
        int active = 0;
        // an empty newest recording says from which number on this member was to write; one that a purge emptied does not
        long startsAt = 0;
        for (final JournalRecordings.Part part : chain.parts()) {
            final Rec r = Rec.of(part);
            long stop = r.stop();
            if (stop == AeronArchive.NULL_POSITION) {
                try {
                    stop = archive.getRecordingPosition(r.id());
                } catch (final RuntimeException positionFailed) {
                    return new Unknown("recording position of active journal recording " + r.id() + ": "
                            + positionFailed);
                }
                if (stop == AeronArchive.NULL_POSITION) {
                    // stopped between the listing and now: read its descriptor stop position again
                    try {
                        stop = archive.getStopPosition(r.id());
                    } catch (final RuntimeException stopFailed) {
                        return new Unknown("stop position of journal recording " + r.id() + ": " + stopFailed);
                    }
                } else {
                    active++;
                }
            }
            if (stop <= r.start()) {
                startsAt = r.start() == 0 ? part.name().firstSeq() : 0;
                continue;
            }
            startsAt = 0;
            final long seq;
            try {
                seq = lastSeq(r, stop, deadlineNs);
            } catch (final RuntimeException readFailed) {
                return new Unknown("last message of journal recording " + r.id() + " [" + r.start() + "," + stop
                        + "): " + readFailed, TailReadBudget.isDeadline(readFailed));
            }
            answered++;
            if (seq == Long.MIN_VALUE) {
                return new Unknown("no journal message in the last term of recording " + r.id() + " [" + r.start()
                        + "," + stop + ")");
            }
            read++;
            max = Math.max(max, Math.min(seq, r.endSeq() - 1)); // what it holds from endSeq on never happened
        }
        if (read == 0) {
            return new NoJournal(listed.size(), startsAt);
        }
        return new Known(max, read, active);
    }

    /**
     * The numbers this archive's recordings hold together. One writer writes a recording, every number after the one
     * before it, so the first and the last message of each say what is in it; what a newer recording replaced does not
     * count. For a restore, before the journal is written.
     *
     * @throws RuntimeException when a recording cannot be read in time
     */
    public Holes holes(final long timeoutNs) {
        final long deadlineNs = clock.nanoTime() + timeoutNs;
        final List<Range> held = new ArrayList<>();
        final JournalRecordings.Chain chain = JournalRecordings.held(
                JournalRecordings.list(archive, channelFragment, streamId), JournalRecordings.MONEY);
        if (chain.refused() != null) {
            throw new IllegalStateException(chain.refused());
        }
        for (final JournalRecordings.Part part : chain.parts()) {
            final Rec r = Rec.of(part);
            long stop = r.stop();
            if (stop == AeronArchive.NULL_POSITION && (stop = archive.getRecordingPosition(r.id()))
                    == AeronArchive.NULL_POSITION) {
                stop = archive.getStopPosition(r.id());
            }
            if (stop > r.start()) {
                final long first = firstSeq(r, stop, deadlineNs);
                final long last = lastSeq(r, stop, deadlineNs);
                if (first == Long.MIN_VALUE || last < first) {
                    throw new IllegalStateException("journal recording " + r.id() + " [" + r.start() + "," + stop
                            + ") begins with record " + first + " and ends with " + last);
                }
                final String misfit = part.misfit(true, first);
                if (misfit != null) {
                    throw new IllegalStateException(misfit);
                }
                if (first < r.endSeq()) {
                    held.add(new Range(first, Math.min(last, r.endSeq() - 1)));
                }
            }
        }
        final List<Range> missing = new ArrayList<>();
        long newest = 0;
        for (final Range r : held) {
            if (newest > 0 && r.first() > newest + 1) {
                missing.add(new Range(newest + 1, r.first() - 1));
            }
            newest = Math.max(newest, r.last());
        }
        return new Holes(held.isEmpty() ? 0 : held.get(0).first(), newest, List.copyOf(missing));
    }

    /** The journalSeq of the first message of a recording (its start is always the start of a frame). */
    private long firstSeq(final Rec r, final long stop, final long deadlineNs) {
        budget.acquireOrThrow(Math.min(stop - r.start(), r.termLength() / 2), deadlineNs);
        final long[] first = {Long.MIN_VALUE};
        new ShadowReplay(aeron, archive, clock).readAll(r.id(), r.start(), stop, (buffer, offset, length, header) -> {
            if (first[0] == Long.MIN_VALUE && length >= JOURNAL_SEQ_OFFSET + Long.BYTES) {
                first[0] = buffer.getLong(offset + JOURNAL_SEQ_OFFSET);
            }
        }, () -> first[0] != Long.MIN_VALUE, deadlineNs);
        return first[0];
    }

    /**
     * The journalSeq of the last message of {@code [max(r.start, base of the term holding stop - 1), stop)}, or
     * {@code Long.MIN_VALUE} when that range holds none.
     */
    private long lastSeq(final Rec r, final long stop, final long deadlineNs) {
        final long want = TailReadBudget.estimate(r.start(), stop, r.termLength(), tail.resumePosition(r.id()));
        budget.acquireOrThrow(want, deadlineNs);
        if (want > 0 && clock.nanoTime() - deadlineNs >= 0) {
            // the room came at the deadline: no replay is started past it (an end that did not move replays nothing)
            budget.settle(want, 0);
            throw new TailReadBudget.DeadlineException("deadline reached as the tail read budget made room ("
                    + budget + ")");
        }
        final long before = tail.replayBytes();
        try {
            final Long seq = tail.last(new ShadowReplay(aeron, archive, clock), r.id(), r.start(), stop,
                    r.termLength(), deadlineNs);
            return seq == null ? Long.MIN_VALUE : seq;
        } finally {
            budget.settle(want, tail.replayBytes() - before);
        }
    }

    /**
     * The recordings the last {@link #read} got an answer for before it ended: a read that ran out of time answered
     * the ones before the one it stopped in.
     */
    @Override
    public int answered() {
        return answered;
    }
}
