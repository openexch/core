// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assume.assumeTrue;

/**
 * Every member's money journal lacks the records 4 to 6 (a hole that MONEY_JOURNAL_ACCEPT_HOLE lets the members run with)
 * and goes on with 7. A projector that holds them goes on; one that lacks even the last stops. Real archives, a real
 * Postgres.
 */
public class ProjectorAcceptedHoleTest {

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    @Test
    public void aProjectorAboveTheHoleGoesOn() throws Exception {
        story(6, false);
    }

    @Test
    public void aProjectorInsideTheHoleStops() throws Exception {
        story(5, true);
    }

    @Test
    public void aProjectorBelowTheHoleStops() throws Exception {
        story(2, true);
    }

    private void story(final int projected, final boolean stops) throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource before = new InProcessJournalSource(procs);
             InProcessJournalSource a = new InProcessJournalSource(procs);
             InProcessJournalSource b = new InProcessJournalSource(procs)) {
            before.newRecording().publish(JournalRecords.range(1, projected));
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(before.endpoint())).start()) {
                InProcessProjector.await(() -> p.hasRows(projected), 90_000, () -> "never projected: " + p.state.render());
            }
            for (final InProcessJournalSource member : List.of(a, b)) {
                member.newRecording().publish(JournalRecords.range(1, 3));
                member.newRecording().publish(JournalRecords.range(7, 9)); // the restarted member's recording
            }
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(a.endpoint(), b.endpoint())).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(9), 90_000,
                        () -> "neither went on nor stopped: " + p.state.render());
                Thread.sleep(500);
                if (stops) {
                    assertEquals("GAP", p.state.haltReason);
                    assertEquals("nothing past the hole", Math.max(projected, 3), p.rows());
                } else {
                    assertFalse(p.state.render(), p.state.halted);
                    assertEquals("dense", "9|1|9", p.scalar("SELECT COUNT(DISTINCT journal_seq) FROM money_journal") + "|"
                            + p.scalar("SELECT MIN(journal_seq) FROM money_journal") + "|"
                            + p.scalar("SELECT MAX(journal_seq) FROM money_journal"));
                }
            }
        }
    }
}
