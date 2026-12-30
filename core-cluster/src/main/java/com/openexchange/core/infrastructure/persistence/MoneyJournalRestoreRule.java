// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.LogExtent;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail.Holes;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The money journal against the state a member restores, as {@link OrderJournalRestoreRule} for the order journal. The
 * log replay after a restore writes only the records above the restored journalSeq S. A member's own snapshot waits
 * until its archive has recorded every record before it, but at file sync level 0 recorded means the page cache: a
 * power loss can keep the snapshot and lose records from before it. With D the newest record this member's archive
 * holds:
 *
 * <ul>
 *   <li>D at S or above: nothing is missing at the end.</li>
 *   <li>no record at all: a member restored from an image it did not journal (a wiped member, one seeded with another
 *   member's snapshot). Its journal rightly starts at S+1, and a reader sees that it does. But when its newest
 *   recording was opened for a record at or below S and is empty, the member was writing that record again and did not
 *   get to it: that is a hole from there to S, as in the next line.</li>
 *   <li>D below S: this member wrote (D, S] or never had it, and can write it no more. It refuses to run
 *   ({@link Refused}, exit 78): a reader would find a hole in the middle of its money journal. Only
 *   {@link #ACCEPT_HOLE_ENV} with exactly this range lets it run.</li>
 * </ul>
 *
 * <p>An accepted hole lies in the middle of the journal once newer records follow it. Every restore looks for such holes
 * and says which there are, with the setting or without it. The setting refuses when it names no hole that is there; one
 * that retention has removed with everything before it is said and does no harm.</p>
 *
 * <p>Numbers of an older recording that a newer one replaced count nowhere here, neither as held nor for the accepted hole
 * ({@code JournalRecordings}).</p>
 *
 * <p>A tail that cannot be read is no proof of a hole: it is logged and counted, and the member runs. The genesis in the
 * recordings' names is not compared with the member's: where no newer recording replaced them, records an earlier genesis
 * left in the same archive hide a hole.</p>
 */
final class MoneyJournalRestoreRule {

    /** {@code <first>-<last>}: the one hole this member may run with. Unset on every member that has none. */
    static final String ACCEPT_HOLE_ENV = "MONEY_JOURNAL_ACCEPT_HOLE";
    /** {@link Outcome#holeRecords} when the journal could not be read. */
    static final long UNKNOWN = -1;

    /** This member's money journal lacks records it cannot write again; the message says what to do. */
    static final class Refused extends JournalRefused {
        Refused(final String message) {
            super(message);
        }
    }

    /**
     * @param readable    false when the journal, or the holes in it, could not be read
     * @param holeRecords how many records are missing inside the retained journal and below the restored state
     */
    record Outcome(boolean readable, long holeRecords) {
    }

    private MoneyJournalRestoreRule() {
    }

    /**
     * {@link #ACCEPT_HOLE_ENV}'s value; null when it is not set.
     *
     * @throws IllegalArgumentException for anything but two numbers from 1 on, the first not above the last
     */
    static Range parseAccepted(final String value) {
        if (value == null) {
            return null;
        }
        if (value.matches("[1-9][0-9]{0,17}-[1-9][0-9]{0,17}")) {
            final int dash = value.indexOf('-');
            final Range range = new Range(Long.parseLong(value.substring(0, dash)),
                    Long.parseLong(value.substring(dash + 1)));
            if (range.first() <= range.last()) {
                return range;
            }
        }
        throw new IllegalArgumentException(ACCEPT_HOLE_ENV + "=" + value + " is not <first>-<last>, the first and the"
                + " last missing money journal record");
    }

    /**
     * Before the log replay emits anything.
     *
     * @param holes    reads what the retained journal lacks; may throw
     * @param path     what was restored, for the lines
     * @param accepted {@link #ACCEPT_HOLE_ENV}, null when it is not set
     * @param older    whether this member can go back to an older state, in words ({@link #olderState})
     * @throws Refused on a hole that is not {@code accepted}, and on an {@code accepted} hole that is not there
     */
    static Outcome check(final MoneyJournalTail.Result tail, final Supplier<Holes> holes, final long restoredSeq,
                         final String path, final Range accepted, final Supplier<String> older) {
        if (tail instanceof MoneyJournalTail.Unknown u) {
            System.err.println("ERROR money journal tail unreadable after the " + path + " restore (" + u.reason()
                    + "): whether this member holds every record up to " + restoredSeq + " is not known"
                    + (accepted == null ? "" : ", and " + ACCEPT_HOLE_ENV + "=" + accepted + " was not compared"));
            return new Outcome(false, UNKNOWN);
        }
        final Range atTheEnd = missingAtTheEnd(tail, restoredSeq);
        if (atTheEnd == null && tail instanceof MoneyJournalTail.NoJournal none) {
            if (accepted != null) {
                throw notThere(accepted, "its archive holds no money journal record at all, which needs no setting");
            }
            System.err.println("money journal on this member starts at " + (restoredSeq + 1) + ": no record of (0, "
                    + restoredSeq + "] here after the " + path + " restore (a restore from an image this member did not"
                    + " journal; recordings without a record: " + none.recordings() + ")");
            return new Outcome(true, 0);
        }
        if (atTheEnd != null && !atTheEnd.equals(accepted)) {
            throw new Refused(hole(atTheEnd, tail instanceof MoneyJournalTail.NoJournal, path, accepted, older.get()));
        }
        if (atTheEnd == null) {
            System.out.println("[money journal] after the " + path + " restore: the local journal at "
                    + ((MoneyJournalTail.Known) tail).seq()
                    + " holds the restored journalSeq " + restoredSeq);
        }
        final Holes read;
        try {
            read = holes.get();
        } catch (final RuntimeException failed) {
            System.err.println("ERROR money journal not searched for holes after the " + path + " restore (" + failed
                    + ")" + (accepted == null || atTheEnd != null ? ""
                    : ": " + ACCEPT_HOLE_ENV + "=" + accepted + " was not compared"));
            if (atTheEnd != null) {
                say(atTheEnd, true);
            }
            return new Outcome(false, UNKNOWN);
        }
        final List<Range> missing = new ArrayList<>(read.missing());
        if (atTheEnd != null) {
            missing.add(atTheEnd);
        }
        if (accepted != null && !missing.contains(accepted)) {
            if (read.oldest() <= accepted.last()) {
                throw notThere(accepted, missing.isEmpty() ? "its journal " + read.oldest() + "-" + read.newest()
                        + " has no hole" : "its journal " + read.oldest() + "-" + read.newest() + " lacks " + missing);
            }
            System.err.println("the accepted money journal hole " + accepted + " is no longer in this member's journal,"
                    + " which starts at " + read.oldest() + " now: remove " + ACCEPT_HOLE_ENV);
        }
        long records = 0;
        for (final Range r : missing) {
            records += r.count();
            say(r, r.equals(accepted));
        }
        return new Outcome(true, records);
    }

    /**
     * The records up to {@code restoredSeq} that this member's journal lacks at its end; null when it lacks none, never
     * was to write them, or could not be read.
     */
    static Range missingAtTheEnd(final MoneyJournalTail.Result tail, final long restoredSeq) {
        final long first = tail instanceof MoneyJournalTail.Known k ? k.seq() + 1
                : tail instanceof MoneyJournalTail.NoJournal none ? none.startsAt() : 0;
        return first > 0 && first <= restoredSeq ? new Range(first, restoredSeq) : null;
    }

    /** A start that restores no state writes every record again: a hole cannot be there. */
    static void checkWithoutRestore(final Range accepted) {
        if (accepted != null) {
            throw notThere(accepted, "it starts from no restored money journal position, and the log replay writes every"
                    + " record");
        }
    }

    private static void say(final Range hole, final boolean accepted) {
        System.err.println("ERROR MONEY JOURNAL HOLE in this member's journal: the records " + hole + " are missing ("
                + hole.count() + ")" + (accepted ? ", accepted by " + ACCEPT_HOLE_ENV : ", not named by "
                + ACCEPT_HOLE_ENV + " at this start") + "; a reader whose cursor is below " + hole.last()
                + " stops at it");
    }

    private static Refused notThere(final Range accepted, final String why) {
        return new Refused("FATAL MONEY JOURNAL HOLE NOT FOUND: " + ACCEPT_HOLE_ENV + "=" + accepted + " names a hole this"
                + " member does not have: " + why + ". This member stops and is not restarted. Remove the setting; if"
                + " there is a hole, the next start says which.");
    }

    private static String hole(final Range hole, final boolean empty, final String path, final Range accepted, final String older) {
        final long held = hole.first() - 1;
        return "FATAL MONEY JOURNAL HOLE: this member's archive " + (empty ? "holds an empty money journal recording that"
                + " was to begin with record " + hole.first() : "holds the money journal up to " + held)
                + " and the restored state (" + path + ") stands at " + hole.last() + "; the records (" + held + ", "
                + hole.last() + "] are not on this disk (a power loss, a log replay that was cut off, or another member's"
                + " snapshot beside this member's own journal) and the log after the snapshot does not bring them back."
                + (accepted == null ? "" : " " + ACCEPT_HOLE_ENV + "=" + accepted + " is not this hole.")
                + " This member stops and is not restarted. What to do, in this order:"
                + " (1) go back to an older state, whose log replay writes the records again: " + older
                + " (2) Reseed this member, its cluster and archive directories together, from a healthy member."
                + " (3) Only when neither is possible on any member, and only when the money database already holds these"
                + " records: set " + ACCEPT_HOLE_ENV + "=" + hole + " on this member. It does when SELECT"
                + " MAX(journal_seq) FROM money_journal is " + hole.last() + " or more; run the money check right after"
                + " the start, before the exchange opens: it must be exact. Below " + hole.last() + " the projector"
                + " stops at the hole, and the records must come from the log archive first.";
    }

    /**
     * Whether {@code ClusterTool invalidate-latest-snapshot} takes this member back to an older state without losing
     * any, in words: an older valid snapshot (or the start of the log), a log that starts at or before it, and a log
     * that reaches the newest snapshot. What the log lacks below the newest snapshot is in that snapshot alone.
     */
    static String olderState(final AeronArchive archive, final File clusterDir) {
        final List<Long> positions;
        final LogExtent log;
        try {
            try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
                if (recordingLog.findLastTermRecordingId() < 0) {
                    return "not possible here, this member has no log of its own.";
                }
            }
            log = LogExtent.local(archive, clusterDir);
            positions = completeSnapshots(archive, clusterDir);
        } catch (final RuntimeException failed) {
            return "this member could not read whether it can (" + failed + ").";
        }
        if (positions.isEmpty()) {
            return "not possible here, no complete snapshot is left in the recording log.";
        }
        final long newest = positions.remove(positions.size() - 1);
        return olderState(clusterDir, log.startPosition, log.position, newest, positions);
    }

    /** The positions of the valid snapshots whose every part is in the archive, ascending. */
    static List<Long> completeSnapshots(final AeronArchive archive, final File clusterDir) {
        final Map<Long, List<RecordingLog.Entry>> snapshots = new TreeMap<>();
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            for (final RecordingLog.Entry e : recordingLog.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid) {
                    snapshots.computeIfAbsent(e.logPosition, p -> new ArrayList<>()).add(e);
                }
            }
        }
        snapshots.values().removeIf(group -> group.stream().noneMatch(e ->
                e.serviceId == ConsensusModule.Configuration.SERVICE_ID) || group.stream().noneMatch(e ->
                e.serviceId >= 0) || group.stream().anyMatch(e -> LogExtent.byId(archive, e.recordingId) == null));
        return new ArrayList<>(snapshots.keySet());
    }

    /** @param older the positions of the complete snapshots below {@code newest}, ascending; what the log reaches stays */
    static String olderState(final File clusterDir, final long logStart, final long logEnd, final long newest,
                             final List<Long> older) {
        final List<Long> positions = new ArrayList<>(older);
        final String extent = "its log is [" + logStart + ", " + logEnd + ") and its newest snapshot is at "
                + newest;
        if (logEnd < newest) {
            return "NOT possible here, and never invalidate this snapshot: " + extent + ", so the snapshot alone holds what"
                    + " the log lost.";
        }
        positions.removeIf(p -> p < logStart);
        if (positions.isEmpty() && logStart > 0) {
            return "not possible here: " + extent + ", with no older snapshot the log still reaches.";
        }
        return "possible here: " + extent + "; " + (positions.isEmpty() ? "without a snapshot it replays the whole log"
                : "older snapshots at " + positions) + ". Run java -cp core-cluster.jar io.aeron.cluster.ClusterTool "
                + clusterDir + " invalidate-latest-snapshot and start the member; the start compares again, and when the"
                + " older state is above the journal too it says so and the step can be repeated.";
    }
}
