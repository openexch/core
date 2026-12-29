// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.LogExtent;
import com.openexchange.cluster.journal.TailReadBudget;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.journal.JournalBeyondLog;
import com.openexchange.core.infrastructure.journal.JournalBeyondLog.Found;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.RecordingLog;
import org.agrona.concurrent.NanoClock;

import java.io.File;
import java.util.List;

/**
 * Whether this member's journals go with a state that lies above its own log.
 *
 * <p>Such a state comes from another member: a snapshot that was copied here, or a newer shadow. This member's journals
 * may then hold records up to that state's numbers, or past them, that were written before the end of its log was lost,
 * while the cluster went on and gave the same numbers other content. The new recording starts above the state, so a
 * reader would take them for true. What tells is the log position in each record: one from above the end of this
 * member's log cannot be shown to be of this history ({@link JournalBeyondLog}).</p>
 *
 * <p>A state this member's own log reaches is never asked about: its records there come from that log. So a member that
 * was stopped, killed or upgraded, or that is far behind its leader, is not concerned.</p>
 */
final class JournalBeyondLogRule {

    /** Test seam only (the rule's negative control): every journal is accepted. */
    static volatile boolean off;

    private final NanoClock clock;
    private final TailReadBudget budget;
    private final long timeoutNs;
    private final File clusterDir;
    private final boolean moneyJournal;
    private final boolean orderJournal;

    /** @param timeoutNs for each of the two journals */
    JournalBeyondLogRule(final NanoClock clock, final TailReadBudget budget, final long timeoutNs, final File clusterDir,
                         final boolean moneyJournal, final boolean orderJournal) {
        this.clock = clock;
        this.budget = budget;
        this.timeoutNs = timeoutNs;
        this.clusterDir = clusterDir;
        this.moneyJournal = moneyJournal;
        this.orderJournal = orderJournal;
    }

    /**
     * Why the journals do not go with the state at {@code statePosition}, one line; null: they do.
     *
     * @param journalSeq the state's last money record, 0 for none
     * @param eventSeq   the state's last order event, 0 for none
     * @param path       what is restored, for the text
     */
    String refusal(final AeronArchive archive, final long statePosition, final long journalSeq, final long eventSeq,
                   final long genesisId, final String path) {
        if (off || !(moneyJournal && journalSeq > 0) && !(orderJournal && eventSeq > 0)) {
            return null;
        }
        final long logEnd = logEnd(archive);
        if (statePosition <= logEnd) {
            return null;
        }
        final JournalBeyondLog journals = new JournalBeyondLog(archive.context().aeron(), archive, clock, budget);
        String what = "";
        if (moneyJournal && journalSeq > 0) {
            what = text("money", journalSeq, () -> journals.money("aeron:ipc",
                    InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, logEnd, journalSeq, timeoutNs));
        }
        if (orderJournal && eventSeq > 0) {
            final String orders = text("order", eventSeq, () -> journals.orders("aeron:ipc",
                    InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, genesisId, logEnd, eventSeq, timeoutNs));
            what += what.isEmpty() || orders.isEmpty() ? orders : "; " + orders;
        }
        return what.isEmpty() ? null : "FATAL JOURNAL OF ANOTHER HISTORY: the state this member restores (" + path
                + ") is at log position " + statePosition + ", its own log in " + archiveDir() + " ends at " + logEnd
                + ", and its journals there hold records from above that end: " + what + ". Nothing on this disk shows"
                + " whether the cluster kept them or wrote others with the same numbers (another member's snapshot beside"
                + " this member's own journals, or a log that lost its end), and readers would take them for true.";
    }

    /** The end of this member for {@code refusal}, with what to do. */
    JournalRefused refused(final AeronArchive archive, final String refusal) {
        return new JournalRefused(refusal + whatToDo(archive, logEnd(archive)));
    }

    private interface Search {
        Found run();
    }

    private static String text(final String journal, final long restoredSeq, final Search search) {
        final Found found;
        try {
            found = search.run();
        } catch (final RuntimeException unreadable) {
            return "the " + journal + " journal cannot be read (" + unreadable + "), so nothing excludes such records";
        }
        return found == null ? "" : "the " + journal + " journal's records " + found.first() + " to " + found.last()
                + " (recording " + found.recordingId() + ", the first of log position " + found.firstPosition()
                + "; the state's last is " + restoredSeq + ")";
    }

    /**
     * Where this member's own log ends as far as it is the cluster's; 0 when it has none. After dropped entries were
     * found and until the member applied the event of the later term, the recording may still hold them:
     * {@link LogExtent#clusterEnd}.
     */
    private long logEnd(final AeronArchive archive) {
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            if (recordingLog.findLastTermRecordingId() < 0) {
                return 0;
            }
        }
        return LogExtent.clusterEnd(archive, clusterDir);
    }

    private File archiveDir() {
        return new File(clusterDir.getAbsoluteFile().getParentFile(), InfrastructureConstants.ARCHIVE_SUB_DIR);
    }

    private String whatToDo(final AeronArchive archive, final long logEnd) {
        String older;
        try {
            final List<Long> reached = MoneyJournalRestoreRule.completeSnapshots(archive, clusterDir);
            final long logStart = LogExtent.local(archive, clusterDir).startPosition;
            final boolean newestReached = !reached.isEmpty() && reached.get(reached.size() - 1) <= logEnd;
            reached.removeIf(p -> p > logEnd || p < logStart);
            older = newestReached ? "not possible here, the newest snapshot is one that this member's log reaches, and no"
                    + " older image was found to replay it from." : reached.isEmpty() && logStart > 0 ? "not possible here, no snapshot is left that this member's log"
                    + " reaches." : "possible here (" + (reached.isEmpty() ? "without a snapshot it replays its whole log"
                    : "at " + reached) + ") while a majority of the other members runs: java -cp core-cluster.jar"
                    + " io.aeron.cluster.ClusterTool " + clusterDir + " invalidate-latest-snapshot, repeated until the"
                    + " newest one left is at or below " + logEnd + ", then start: the member replays its log, gets the rest"
                    + " from the leader and writes the records again. NEVER while no other member runs: this snapshot may"
                    + " then be the only place that holds what the log lost.";
        } catch (final RuntimeException failed) {
            older = "this member could not read whether it can (" + failed + ").";
        }
        return " This member stops and is not restarted. What to do, in this order: (1) go back to an older snapshot: "
                + older + " (2) Reseed this member from a healthy one: its folders " + clusterDir + " and " + archiveDir()
                + " together. Set the old ones aside, do not delete them: they can hold the only copy of a record.";
    }
}
