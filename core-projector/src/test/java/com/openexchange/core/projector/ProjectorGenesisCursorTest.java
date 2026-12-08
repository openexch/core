// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

/**
 * The cursor a retention pusher delivers for {@code money-projector}: the genesis id, the epoch high-water and the last
 * committed journalSeq, published as one snapshot, unbound (-1) until the projector has bound to a journal; and a money
 * history that goes below what the projector committed is refused, never carried over. Real archives, a real Postgres.
 */
public class ProjectorGenesisCursorTest {

    private static final long GENESIS = 7L;
    private static final long NEXT_GENESIS = 8L;

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    // ---- the gauges, from the snapshot ----

    @Test
    public void theGaugesAreUnboundBeforeTheFirstBind() {
        final ProjectorState state = new ProjectorState();
        final String metrics = new ProjectorMetricsServer(state).render();
        assertEquals(-1L, gauge(metrics, "projector_journal_genesis_id"));
        assertEquals(-1L, gauge(metrics, "projector_epoch_high_water"));
        assertEquals(-1L, gauge(metrics, "projector_last_journal_seq"));
    }

    @Test
    public void theThreeGaugesAreRenderedFromOneSnapshot() {
        final ProjectorState state = new ProjectorState();
        state.cursor = new ProjectorState.Cursor(GENESIS, 40, 42);
        final String metrics = new ProjectorMetricsServer(state).render();
        assertEquals(GENESIS, gauge(metrics, "projector_journal_genesis_id"));
        assertEquals(40L, gauge(metrics, "projector_epoch_high_water"));
        assertEquals(42L, gauge(metrics, "projector_last_journal_seq"));
        assertTrue(state.render(), state.render().contains("genesis=7 epochHwm=40 lastJournalSeq=42"));
    }

    @Test
    public void theGenesisSettingIsAGenesisIdOrUnset() {
        assertEquals(-1L, ProjectorConfig.genesisId(null));
        assertEquals(-1L, ProjectorConfig.genesisId(" "));
        assertEquals(42L, ProjectorConfig.genesisId("42"));
        assertEquals(Long.MAX_VALUE, ProjectorConfig.genesisId(Long.toString(Long.MAX_VALUE)));
        for (final String bad : List.of("0", "-1", "-7", "abc", "1.5")) {
            try {
                ProjectorConfig.genesisId(bad);
                fail(ProjectorConfig.GENESIS_ID_ENV + "=" + bad + " was accepted");
            } catch (final IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(ProjectorConfig.GENESIS_ID_ENV));
            }
        }
    }

    // ---- bind, and a genesis change ----

    @Test
    public void aProjectorThatCannotReachItsJournalStaysUnbound() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final String nobody = "localhost:" + ProjectorProcesses.freePort();
        try (InProcessProjector p = projector(List.of(nobody), GENESIS).start()) {
            InProcessProjector.await(() -> p.state.errors >= 1, 60_000,
                    () -> "the epoch against an unreachable archive never failed: " + p.state.render());
            assertTrue("the epoch read the Postgres high-water before it tried the archive", p.state.epochs >= 1);
            assertEquals("not bound: no journal attached", ProjectorState.Cursor.UNBOUND, p.state.cursor);
            assertEquals(-1L, gauge(new ProjectorMetricsServer(p.state).render(), "projector_journal_genesis_id"));
        }
    }

    @Test
    public void theCursorCarriesTheGenesisFromTheBindAndANewGenesisStartsFromItsOwnHistory() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource first = new InProcessJournalSource(procs)) {
            first.newRecording().publish(JournalRecords.range(1, 5));
            try (InProcessProjector p = projector(List.of(first.endpoint()), GENESIS)) {
                assertEquals("before the start", ProjectorState.Cursor.UNBOUND, p.state.cursor);
                p.start();
                InProcessProjector.await(() -> p.state.halted || p.hasRows(5), 60_000,
                        () -> "genesis 7 was not projected: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 5), p.state.cursor);
                final String metrics = new ProjectorMetricsServer(p.state).render();
                assertEquals(GENESIS, gauge(metrics, "projector_journal_genesis_id"));
                assertEquals(0L, gauge(metrics, "projector_epoch_high_water"));
                assertEquals(5L, gauge(metrics, "projector_last_journal_seq"));
            }
            // a restart on the same history binds at its high-water
            try (InProcessProjector p = projector(List.of(first.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.state.duplicateRecords >= 5, 60_000,
                        () -> "the restart did not replay: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals(new ProjectorState.Cursor(GENESIS, 5, 5), p.state.cursor);
            }
        }
        // genesis 8: a new core journal, and the money history emptied for it
        exec("TRUNCATE money_journal_leg, money_journal");
        try (InProcessJournalSource second = new InProcessJournalSource(procs)) {
            second.newRecording().publish(JournalRecords.range(1, 2));
            try (InProcessProjector p = projector(List.of(second.endpoint()), NEXT_GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(2), 60_000,
                        () -> "genesis 8 was not projected: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals("nothing of genesis 7 is carried over", new ProjectorState.Cursor(NEXT_GENESIS, 0, 2),
                        p.state.cursor);
                assertEquals(NEXT_GENESIS,
                        gauge(new ProjectorMetricsServer(p.state).render(), "projector_journal_genesis_id"));
            }
        }
    }

    @Test
    public void anUnsetGenesisPublishesTheCursorUnderGenesisMinusOne() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), ProjectorState.Cursor.NONE).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(-1, 0, 3), p.state.cursor);
            }
        }
    }

    // ---- a history reset under the running projector is refused ----

    @Test
    public void aHistoryEmptiedUnderALiveFollowIsRefusedAtTheNextCommit() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 3), p.state.cursor);
                exec("TRUNCATE money_journal_leg, money_journal");
                source.publish(JournalRecords.record(4));
                awaitRefused(p);
                assertEquals("nothing of the batch above the emptied history is committed", 0, p.rows());
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains("committing journalSeq 4..4"));
            }
        }
    }

    @Test
    public void aLowerHighWaterAtAnEpochStartIsRefused() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(4), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 4), p.state.cursor);
                // the newest rows go (a restore from an older copy), then the followed recording stops: the next
                // epoch reads high-water 2 under a cursor of 4
                exec("DELETE FROM money_journal_leg WHERE journal_seq > 2; DELETE FROM money_journal WHERE journal_seq > 2");
                final long epochs = p.state.epochs;
                source.newRecording();
                awaitRefused(p);
                assertEquals("the refusal came at an epoch start", epochs, p.state.epochs);
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains("high-water is 2, below journalSeq 4"));
                assertEquals("nothing projected over the older history", 2, p.rows());
            }
        }
    }

    // ---- helpers ----

    private void awaitRefused(final InProcessProjector p) throws Exception {
        InProcessProjector.await(() -> p.state.halted, 90_000,
                () -> "a history below the committed cursor was not refused: " + p.state.render());
        Thread.sleep(300);
        assertEquals("HISTORY_RESET", p.state.haltReason);
        assertEquals("the cursor is withdrawn", ProjectorState.Cursor.UNBOUND, p.state.cursor);
        final String metrics = new ProjectorMetricsServer(p.state).render();
        assertEquals(-1L, gauge(metrics, "projector_journal_genesis_id"));
        assertEquals(-1L, gauge(metrics, "projector_epoch_high_water"));
        assertEquals(-1L, gauge(metrics, "projector_last_journal_seq"));
        assertEquals("the refusal handler (production: exit 1) ran once", 1, p.refusals.size());
    }

    private InProcessProjector projector(final List<String> endpoints, final long genesisId) {
        return new InProcessProjector(procs, "core", endpoints, true, true,
                ProjectorConfig.DEFAULT_GAP_UNFILLED_PARK_MS, "core", genesisId);
    }

    private void exec(final String sql) throws Exception {
        try (Connection c = java.sql.DriverManager.getConnection(procs.jdbcUrl("core"), "core", "");
             Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    /** The value of the unlabelled series {@code name}. */
    static long gauge(final String metrics, final String name) {
        for (final String line : metrics.split("\n")) {
            if (line.startsWith(name + " ")) {
                return Long.parseLong(line.substring(name.length() + 1).trim());
            }
        }
        throw new AssertionError("no series " + name + " in\n" + metrics);
    }
}
