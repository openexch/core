// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * The projector applies its packaged migrations itself ({@link ProjectorSchema}), on a real PostgreSQL:
 * <ul>
 *   <li>an empty database gets V001 to V007, each recorded with its sha256; a second start applies nothing;</li>
 *   <li>a recorded sha256 that differs, a gap in the record, a recorded version the jar does not carry, and a
 *       database migrated by hand (relations, no record) each refuse and change nothing;</li>
 *   <li>appliers starting at once take turns on the advisory lock: one applies, the others find the work done;</li>
 *   <li>V005 refusing a history in milliseconds leaves the database as it was (no record row) and the projector
 *       process exits 78 with the one line, every time it is started.</li>
 * </ul>
 */
public class ProjectorSchemaPgTest {

    private static final String RECORD_ROWS = "SELECT string_agg(version || ':' || name || ':' || sha256 || ':' "
            + "|| how, ',' ORDER BY version) FROM " + ProjectorSchema.RECORD;

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    private void emptyDatabase() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of());
    }

    private Connection connect() throws Exception {
        return DriverManager.getConnection(procs.jdbcUrl("core"), "core", "");
    }

    private ProjectorSchema.Outcome migrate(final List<ProjectorSchema.Migration> migrations) throws Exception {
        try (Connection c = connect()) {
            return ProjectorSchema.migrate(c, migrations, System.out::println);
        }
    }

    private ProjectorSchema.Refused refused(final List<ProjectorSchema.Migration> migrations) {
        return assertThrows(ProjectorSchema.Refused.class, () -> migrate(migrations));
    }

    private static String expectedRecord(final List<ProjectorSchema.Migration> migrations) {
        final List<String> rows = new ArrayList<>();
        for (final ProjectorSchema.Migration m : migrations) {
            rows.add(m.version() + ":" + m.name() + ":" + m.sha256() + ":applied");
        }
        return String.join(",", rows);
    }

    @Test
    public void anEmptyDatabaseGetsEveryMigrationRecordedWithItsSha256() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        final ProjectorSchema.Outcome outcome = migrate(packaged);
        assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS, outcome.applied());
        assertEquals(List.of(), outcome.present());
        assertEquals(expectedRecord(packaged), procs.query(RECORD_ROWS));
        assertEquals("the schema of V005: microsecond time, request ids, the v2 view and functions", "1|1|2|1|1",
                procs.query(
                "SELECT (SELECT count(*) FROM information_schema.columns WHERE table_name = 'money_journal' "
                        + "AND column_name = 'cluster_time_us') || '|' || "
                        + "(SELECT count(*) FROM information_schema.columns WHERE table_name = 'money_journal_pruned' "
                        + "AND column_name = 'max_before_us') || '|' || "
                        + "(SELECT count(*) FROM information_schema.columns WHERE table_name = 'money_journal' "
                        + "AND column_name LIKE 'request_id_%') || '|' || "
                        + "(SELECT count(*) FROM pg_views WHERE viewname = 'gateway_balance_movements_v2') || '|' || "
                        + "(SELECT count(*) FROM pg_proc WHERE proname = 'money_history_prune_v2')"));
        assertEquals("the session lock is released", "0", procs.query(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'"));
    }

    @Test
    public void aSecondStartAppliesNothing() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        migrate(packaged);
        final String before = procs.query("SELECT string_agg(recorded_at::text, ',' ORDER BY version) FROM "
                + ProjectorSchema.RECORD);
        final ProjectorSchema.Outcome again = migrate(packaged);
        assertEquals(List.of(), again.applied());
        assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS, again.present());
        assertEquals("the record is untouched", before, procs.query("SELECT string_agg(recorded_at::text, ',' "
                + "ORDER BY version) FROM " + ProjectorSchema.RECORD));
        // a database at V003 gets V004 to V007 only
        procs.createEmptyDatabase("core_v3");
        try (Connection c = DriverManager.getConnection(procs.jdbcUrl("core_v3"), "core", "")) {
            assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS.subList(0, 3),
                    ProjectorSchema.migrate(c, packaged.subList(0, 3), System.out::println).applied());
            final ProjectorSchema.Outcome rest = ProjectorSchema.migrate(c, packaged, System.out::println);
            assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS.subList(0, 3), rest.present());
            assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS.subList(3, 7), rest.applied());
        }
    }

    @Test
    public void aRecordedSha256ThatDiffersIsRefused() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        migrate(packaged);
        procs.query("UPDATE " + ProjectorSchema.RECORD + " SET sha256 = 'not-the-file' WHERE version = 3");
        final String record = procs.query(RECORD_ROWS);
        ProjectorSchema.Refused r = refused(packaged);
        assertTrue(r.getMessage(), r.getMessage().startsWith("money schema refused: V003 is recorded as "
                + "V003__money_history_retention.sql with sha256 not-the-file, this build carries "
                + "V003__money_history_retention.sql with sha256 " + packaged.get(2).sha256()));
        assertEquals(78, r.exitCode());
        assertEquals("nothing changed", record, procs.query(RECORD_ROWS));
        // the other way round: the database as applied, a jar whose V005 is another file
        procs.query("UPDATE " + ProjectorSchema.RECORD + " SET sha256 = '" + packaged.get(2).sha256()
                + "' WHERE version = 3");
        final List<ProjectorSchema.Migration> edited = new ArrayList<>(packaged.subList(0, 4));
        edited.add(ProjectorSchema.migration(packaged.get(4).name(), (packaged.get(4).sql() + "\n-- edited\n")
                .getBytes(StandardCharsets.UTF_8)));
        edited.addAll(packaged.subList(5, packaged.size()));
        r = refused(edited);
        assertTrue(r.getMessage(), r.getMessage().contains("V005 is recorded as V005__cluster_time_us.sql with sha256 "
                + packaged.get(4).sha256()));
        assertEquals("nothing changed", expectedRecord(packaged), procs.query(RECORD_ROWS));
    }

    @Test
    public void aGapInTheRecordIsRefused() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        migrate(packaged.subList(0, 3));
        procs.query("DELETE FROM " + ProjectorSchema.RECORD + " WHERE version = 2");
        final ProjectorSchema.Refused r = refused(packaged);
        assertTrue(r.getMessage(), r.getMessage().startsWith("money schema refused: the record "
                + ProjectorSchema.RECORD + " has a gap: version 3 is recorded, V002 is not"));
        assertEquals("V004 and V005 were not applied", "1,3", procs.query(
                "SELECT string_agg(version::text, ',' ORDER BY version) FROM " + ProjectorSchema.RECORD));
        assertEquals("no request id columns", "0", procs.query("SELECT count(*) FROM information_schema.columns "
                + "WHERE table_name = 'money_journal' AND column_name LIKE 'request_id_%'"));
    }

    @Test
    public void aDatabaseAheadOfTheJarIsRefused() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        migrate(packaged);
        // an older jar (V001 to V003) over this schema
        ProjectorSchema.Refused r = refused(packaged.subList(0, 3));
        assertTrue(r.getMessage(), r.getMessage().startsWith("money schema refused: the database records version 7 "
                + "(V007__catalog_identity.sql), which this build does not carry (it carries V001 to V003)"));
        // a newer build's V008 recorded
        procs.query("INSERT INTO " + ProjectorSchema.RECORD + " (version, name, sha256, how) VALUES "
                + "(8, 'V008__future.sql', 'x', 'applied')");
        r = refused(packaged);
        assertTrue(r.getMessage(), r.getMessage().contains("records version 8 (V008__future.sql)"));
        assertEquals("8", procs.query("SELECT max(version) FROM " + ProjectorSchema.RECORD));
    }

    @Test
    public void aDatabaseMigratedByHandIsRefused() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(ProjectorProcesses.PROJECTOR_MIGRATIONS); // psql, no record
        final ProjectorSchema.Refused r = refused(ProjectorSchema.packaged());
        assertTrue(r.getMessage(), r.getMessage().startsWith("money schema refused: the database holds relations of "
                + "the money schema (money_journal, money_journal_leg, "));
        assertTrue(r.getMessage(), r.getMessage().contains("it was migrated by hand"));
        assertEquals("no record created", "f", procs.query("SELECT to_regclass('" + ProjectorSchema.RECORD
                + "') IS NOT NULL"));
    }

    @Test
    public void appliersStartingAtOnceTakeTurnsOnTheAdvisoryLock() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        final ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            // another applier holds the lock: this one waits, and has done nothing
            final Future<ProjectorSchema.Outcome> waiting;
            try (Connection holder = connect()) {
                try (PreparedStatement s = holder.prepareStatement("SELECT pg_advisory_lock(?)")) {
                    s.setLong(1, ProjectorSchema.LOCK_KEY);
                    s.execute();
                }
                waiting = pool.submit(() -> migrate(packaged));
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!procs.query("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted")
                        .equals("1")) {
                    assertTrue("the applier waits on the lock", System.nanoTime() < deadline);
                    Thread.sleep(50);
                }
                Thread.sleep(500);
                assertFalse("still waiting", waiting.isDone());
                assertEquals("nothing done while it waits", "f", procs.query("SELECT to_regclass('"
                        + ProjectorSchema.RECORD + "') IS NOT NULL"));
            } // the holder's session ends: its lock goes with it
            assertEquals(ProjectorProcesses.PROJECTOR_MIGRATIONS, waiting.get(60, TimeUnit.SECONDS).applied());

            // four appliers released at once on another empty database: one applies everything, three find it done
            procs.createEmptyDatabase("core_race");
            final CountDownLatch go = new CountDownLatch(1);
            final List<Future<ProjectorSchema.Outcome>> racers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                racers.add(pool.submit(() -> {
                    try (Connection c = DriverManager.getConnection(procs.jdbcUrl("core_race"), "core", "")) {
                        go.await();
                        return ProjectorSchema.migrate(c, packaged, System.out::println);
                    }
                }));
            }
            go.countDown();
            int appliedAll = 0;
            int foundDone = 0;
            for (final Future<ProjectorSchema.Outcome> f : racers) {
                final ProjectorSchema.Outcome o = f.get(60, TimeUnit.SECONDS);
                appliedAll += o.applied().equals(ProjectorProcesses.PROJECTOR_MIGRATIONS) ? 1 : 0;
                foundDone += o.applied().isEmpty() && o.present().equals(ProjectorProcesses.PROJECTOR_MIGRATIONS)
                        ? 1 : 0;
            }
            assertEquals("one applier applied V001 to V005", 1, appliedAll);
            assertEquals("three found them recorded", 3, foundDone);
        } finally {
            pool.shutdownNow();
        }
        try (Connection c = DriverManager.getConnection(procs.jdbcUrl("core_race"), "core", "");
             var s = c.createStatement();
             var rs = s.executeQuery("SELECT count(*), count(DISTINCT version) FROM " + ProjectorSchema.RECORD)) {
            rs.next();
            assertEquals(7, rs.getInt(1));
            assertEquals(7, rs.getInt(2));
        }
    }

    @Test
    public void ofTwoProjectorProcessesStartingAtOnceOneAppliesTheSchemaAndTheOtherExits() throws Exception {
        emptyDatabase();
        final Path base = procs.dir("projector-schema-race-");
        final ProjectorProcesses.Projector a = procs.projectorOnDatabase(base, Map.of(), "core");
        final ProjectorProcesses.Projector b = procs.projectorOnDatabase(base, Map.of(), "core");
        final String done = "[PROJECTOR] money schema: V001 to V007 recorded in " + ProjectorSchema.RECORD;
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (a.process().isAlive() && b.process().isAlive()) {
            assertTrue("both keep running: " + a.out() + b.out(), System.nanoTime() < deadline);
            Thread.sleep(200);
        }
        final ProjectorProcesses.Projector writer = a.process().isAlive() ? a : b;
        final ProjectorProcesses.Projector second = writer == a ? b : a;
        assertEquals(second.out(), 1, ProjectorProcesses.awaitExit(second.process(), 10_000));
        assertTrue(second.out(), second.out().contains("money-projector FATAL (exit 1): [PROJECTOR] another money "
                + "projector writes this database: PostgreSQL session pid "));
        assertFalse("the second one never touched the schema: " + second.out(),
                second.out().contains("[PROJECTOR] money schema"));
        ProjectorProcesses.awaitLine(writer.process(), writer.log(), done, 60_000);
        for (final String name : ProjectorProcesses.PROJECTOR_MIGRATIONS) {
            assertEquals(name + " applied by the writer", 1, count(writer.out(), "money schema: applied " + name));
        }
        assertEquals(expectedRecord(ProjectorSchema.packaged()), procs.query(RECORD_ROWS));
        assertEquals(143, ProjectorProcesses.sigterm(writer));
    }

    @Test
    public void aMigrationTheDatabaseRefusesChangesNothingAndTheProjectorExits78() throws Exception {
        emptyDatabase();
        final List<ProjectorSchema.Migration> packaged = ProjectorSchema.packaged();
        migrate(packaged.subList(0, 4));
        // a history of the previous unit: a movement timed in milliseconds
        procs.query("INSERT INTO money_journal (journal_seq, log_position, movement_type, cluster_time_ms, user_id, "
                + "asset_id, amount, balance_after, request_id_high, request_id_low) "
                + "VALUES (1, 64, 2, 1700000000000, 7, 0, 5, 5, 9, 1)");
        final String schema = "SELECT (SELECT string_agg(column_name, ',' ORDER BY column_name) FROM "
                + "information_schema.columns WHERE table_name IN ('money_journal', 'money_journal_pruned') "
                + "AND (column_name LIKE 'cluster_time%' OR column_name LIKE 'max_before%')) || '|' || "
                + "(SELECT string_agg(viewname, ',' ORDER BY viewname) FROM pg_views WHERE viewname LIKE "
                + "'gateway_balance_movements%') || '|' || (SELECT string_agg(proname, ',' ORDER BY proname) FROM "
                + "pg_proc WHERE proname LIKE 'money_history_%')";
        final String before = procs.query(schema);
        assertEquals("cluster_time_ms,max_before_ms|gateway_balance_movements_v1|money_history_adopt_v1,"
                + "money_history_prune_v1", before);

        final ProjectorSchema.Refused r = refused(packaged);
        assertTrue(r.getMessage(), r.getMessage().startsWith("money schema refused: V005__cluster_time_us.sql was "
                + "refused by the database, nothing of it was applied: cluster time migration refused: 1 movements "
                + "carry a cluster time in milliseconds"));
        assertTrue(r.getMessage(), r.getMessage().endsWith("(SQLSTATE P0001)"));
        assertEquals("the schema is as it was", before, procs.query(schema));
        assertEquals("no record row for V005", expectedRecord(packaged.subList(0, 4)), procs.query(RECORD_ROWS));
        assertEquals("the history is untouched", "1700000000000",
                procs.query("SELECT cluster_time_ms FROM money_journal"));
        assertEquals("the session lock is released", "0", procs.query(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'"));

        // the projector refuses its start with the one line, exit 78 (never restarted), each time it is started
        final Path base = procs.dir("projector-schema-refused-");
        for (int i = 0; i < 2; i++) {
            final ProjectorProcesses.Projector p = procs.projectorOnDatabase(base, Map.of(), "core");
            assertEquals(p.out(), 78, ProjectorProcesses.awaitExit(p.process(), 30_000));
            final String out = p.out();
            assertTrue(out, out.contains("money-projector FATAL (exit 78): money schema refused: "
                    + "V005__cluster_time_us.sql was refused by the database, nothing of it was applied: cluster time "
                    + "migration refused: 1 movements carry a cluster time in milliseconds"));
            assertFalse("it never started the agent: " + out, out.contains("[PROJECTOR] starting"));
            assertEquals("the schema is as it was", before, procs.query(schema));
            assertEquals(expectedRecord(packaged.subList(0, 4)), procs.query(RECORD_ROWS));
        }
    }

    private static int count(final String text, final String token) {
        int n = 0;
        for (int i = text.indexOf(token); i >= 0; i = text.indexOf(token, i + token.length())) {
            n++;
        }
        return n;
    }
}
