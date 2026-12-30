// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.journal.WriterRecording;
import org.agrona.concurrent.AgentTerminationException;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NanoClock;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * The end of a member's start: every journal it writes has its new recording in the archive's catalog, and that catalog
 * is on the disk.
 *
 * <p>A new recording is named from the first number after the state the member starts from, and readers take an older one
 * only below that. A member whose log lost its end holds journal records of the lost entries. Without the new recording
 * nothing on the disk says so once its log has grown past them again. So the member does nothing that can make its log
 * grow before.</p>
 */
public final class JournalsListed {

    /** One journal: whether its recording is listed, and what its writer does when it is not. */
    private record Journal(String title, WriterRecording recording, Supplier<String> writer) {
    }

    private final List<Journal> journals = new ArrayList<>();
    private final NanoClock clock;
    private final long limitNs;

    public JournalsListed(final NanoClock clock) {
        this(clock, JournalWait.STUCK_LIMIT_MS);
    }

    JournalsListed(final NanoClock clock, final long limitMs) {
        this.clock = clock;
        this.limitNs = TimeUnit.MILLISECONDS.toNanos(limitMs);
    }

    public JournalsListed journal(final MoneyJournal journal) {
        return journal == null ? this : journal("money", journal.writerWait());
    }

    public JournalsListed journal(final OrderJournal journal) {
        return journal == null ? this : journal("order", journal.writerWait());
    }

    JournalsListed journal(final String title, final JournalWait writer) {
        journals.add(new Journal(title, writer.recording(), writer::connection));
        return this;
    }

    public boolean none() {
        return journals.isEmpty();
    }

    /**
     * Waits, on the service thread, at most {@link JournalWait#STUCK_LIMIT_MS} for both steps together. It begins when
     * the writers may open their recordings, so before or at a writer's first attempt. Only time this thread saw pass
     * counts, as for every wait on a writer.
     *
     * @param idle   between two looks
     * @param client serves what needs this thread while it waits
     * @param force  brings the catalog to the disk; on a thread of its own, as a disk can hang
     * @return null: done. Else what is missing, for the line the member ends with.
     */
    public String await(final IdleStrategy idle, final Runnable client, final Callable<Void> force) {
        final long startNs = clock.nanoTime();
        long lastNs = startNs;
        long spentNs = 0;
        long listedNs = 0;
        FutureTask<Void> forced = null;
        idle.reset();
        while (true) {
            if (forced == null && journals.stream().allMatch(j -> j.recording().generation() > 0)) {
                listedNs = clock.nanoTime() - startNs;
                forced = new FutureTask<>(force);
                final Thread thread = new Thread(forced, "archive-catalog-force");
                thread.setDaemon(true);
                thread.start();
            }
            if (forced != null && forced.isDone()) {
                return result(forced, listedNs, clock.nanoTime() - startNs);
            }
            final long nowNs = clock.nanoTime();
            spentNs += Math.min(nowNs - lastNs, JournalWait.MAX_STEP_NS);
            lastNs = nowNs;
            if (spentNs >= limitNs) {
                return missing(forced != null);
            }
            if (Thread.currentThread().isInterrupted()) {
                throw new AgentTerminationException("closed while the journals' recordings were opened");
            }
            client.run();
            idle.idle();
        }
    }

    private static String result(final FutureTask<Void> forced, final long listedNs, final long doneNs) {
        try {
            forced.get();
        } catch (final ExecutionException failed) {
            return "the archive's catalog could not be brought to the disk: " + failed.getCause();
        } catch (final InterruptedException closed) {
            throw new AgentTerminationException("closed while the archive's catalog was brought to the disk");
        }
        System.out.println("[JOURNAL-START] the journals' recordings were listed after "
                + TimeUnit.NANOSECONDS.toMicros(listedNs) + " us, the archive's catalog was on the disk after "
                + TimeUnit.NANOSECONDS.toMicros(doneNs) + " us");
        return null;
    }

    private String missing(final boolean listed) {
        final String limit = " within " + TimeUnit.NANOSECONDS.toMillis(limitNs) + " ms";
        if (listed) {
            return "the archive's catalog was not on the disk" + limit + ": the disk did not answer";
        }
        final StringBuilder text = new StringBuilder("the archive did not list the recording of");
        String separator = " ";
        for (final Journal j : journals) {
            if (j.recording().generation() <= 0) {
                text.append(separator).append("the ").append(j.title()).append(" journal (").append(j.writer().get())
                        .append(')');
                separator = ", ";
            }
        }
        return text.append(limit).toString();
    }
}
