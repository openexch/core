// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import io.aeron.archive.Archive;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * The archive pings every control session, and ends one whose client reads none of the pings once they fill half a
 * term: after 8.5 minutes at a ping a second and 64 KiB terms. Here it pings every 5 ms, so a session nobody reads ends
 * within about 4 seconds, and the journal takes longer than that to project. Real archive, real Postgres.
 */
public class ProjectorLongReplayTest {

    private static final long PING_MS = 5;
    private static final long UNREAD_SESSION_MS = 6_000;

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private InProcessJournalSource source;

    @Before
    public void setUp() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        source = new InProcessJournalSource(procs, new Archive.Context()
                .sessionLivenessCheckIntervalNs(TimeUnit.MILLISECONDS.toNanos(PING_MS))
                .connectTimeoutNs(TimeUnit.SECONDS.toNanos(1)));
    }

    @After
    public void cleanUp() throws Exception {
        if (source != null) {
            source.close();
        }
        procs.close();
    }

    /** Records without a pause: every insert batch waits a little for the database. */
    @Test(timeout = 180_000)
    public void aJournalThatTakesLongerThanAnUnreadSessionLivesIsReadInOneEpoch() throws Exception {
        story(30_000, "NEW.journal_seq % 256 = 0", 0.1);
    }

    /** One transaction that waits for the database longer than an unread session lives. */
    @Test(timeout = 180_000)
    public void aTransactionThatWaitsLongerThanAnUnreadSessionLivesKeepsTheReplay() throws Exception {
        story(2_000, "NEW.journal_seq = 1000", 9);
    }

    private void story(final int records, final String when, final double seconds) throws Exception {
        // two recordings: the second one is asked for only after the first one was read
        source.newRecording().publish(JournalRecords.range(1, records - 10));
        source.newRecording().publish(JournalRecords.range(records - 9, records));
        try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint()))) {
            try (Connection c = p.dataSource.getConnection(); Statement s = c.createStatement()) {
                s.execute("CREATE FUNCTION slow_row() RETURNS trigger LANGUAGE plpgsql AS "
                        + "$$ BEGIN PERFORM pg_sleep(" + seconds + "); RETURN NEW; END $$");
                s.execute("CREATE TRIGGER slow_row BEFORE INSERT ON money_journal FOR EACH ROW WHEN (" + when
                        + ") EXECUTE FUNCTION slow_row()");
            }
            final long t0 = System.nanoTime();
            p.start();
            InProcessProjector.await(() -> p.hasRows(records), 90_000, () -> "never projected: " + p.state.render());
            final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            assertTrue("longer than an unread session lives: " + tookMs, tookMs > UNREAD_SESSION_MS);
            Thread.sleep(12_000); // past the next look at the archive, which needs the session
            System.out.println("[long replay] " + records + " records in " + tookMs + " ms: " + p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            assertEquals("read in one epoch: " + p.state.render(), 1, p.state.epochs);
            assertEquals("no error: " + p.state.render(), 0, p.state.errors);
        }
    }
}
