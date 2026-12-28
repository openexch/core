// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.testkit.RecordedLogFixture;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import io.aeron.archive.client.AeronArchive;
import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The money journal's writer spins on its ring, so a poll that allocates is garbage at the full speed of a core. */
public class MoneyJournalWriterAllocationTest {

    private static final int POLLS = 200;
    private static final com.sun.management.ThreadMXBean THREADS =
            (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();

    private static long allocated() {
        return THREADS.getCurrentThreadAllocatedBytes();
    }

    /** The least one round of {@link #POLLS} polls allocated: another round may hold the periodic stats line. */
    private static long leastPerRound(final MoneyJournal journal, final MoneyJournalWriterAgent agent, final int entries) {
        long seq = agent.lastJournalSeq();
        long least = Long.MAX_VALUE;
        for (int round = 0; round < 10; round++) {
            long bytes = 0;
            for (int poll = 0; poll < POLLS; poll++) {
                for (int i = 0; i < entries; i++) {
                    seq++;
                    journal.onDeposit(seq, 1, 0, 5, 5 * seq, 1_000, seq * 64, 0, seq);
                }
                final long probe = -allocated() + allocated();
                final long before = allocated();
                final int drained = agent.doWork();
                // reading the counter may allocate once by itself: in the probe that is no credit for the poll
                bytes += Math.max(0, allocated() - before - probe);
                assertEquals(entries, drained);
            }
            least = Math.min(least, bytes);
        }
        assertEquals("every entry written", seq, agent.lastJournalSeq());
        return least;
    }

    private static AeronArchive.Context context(final RecordedLogFixture fx) {
        return new AeronArchive.Context().aeronDirectoryName(fx.aeronDirectoryName())
                .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc");
    }

    @Test
    public void aPollAllocatesNothingWithAnEmptyRingAndWithEntries() throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final MoneyJournal journal = new MoneyJournal(1 << 20);
            journal.startsAt(1, 77);
            final MoneyJournalWriterAgent agent = new MoneyJournalWriterAgent(journal, () -> context(fx),
                    InfrastructureConstants.MONEY_JOURNAL_CHANNEL, InfrastructureConstants.MONEY_JOURNAL_STREAM_ID);
            try {
                journal.onDeposit(1, 1, 0, 5, 5, 1_000, 64, 0, 1);
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (agent.writtenEntries() == 0 && System.nanoTime() < deadline) {
                    agent.doWork();
                    Thread.sleep(1);
                }
                assertEquals("connected and written", 1, agent.lastJournalSeq());
                assertEquals("bytes of " + POLLS + " empty polls", 0, leastPerRound(journal, agent, 0));
                assertEquals("bytes of " + POLLS + " polls of 3 entries", 0, leastPerRound(journal, agent, 3));
                assertTrue(agent.writtenEntries() > POLLS);
            } finally {
                agent.onClose();
            }
        }
    }
}
