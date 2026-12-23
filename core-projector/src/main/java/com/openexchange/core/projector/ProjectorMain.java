// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.cluster.EngineLifecycle;
import com.openexchange.core.config.SettingRefused;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.CloseHelper;
import org.agrona.ErrorHandler;

import java.io.IOException;

/**
 * Money projector entry point: core money journal (Aeron Archive recording) -> Postgres.
 *
 * Runs on the media driver {@link ProjectorDriver} selects: by default a lightweight embedded driver (own /dev/shm
 * dir, SHARED threading - the projector is backoff-idle by nature, it must never busy-spin on the shared box), in
 * production the external aeronmd at AERON_DIR ({@code PROJECTOR_DRIVER_MODE=external}); then one
 * {@link ProjectorAgent} thread, the {@link CoreSession} thread that answers the core's start checks and the metrics server. A setting it cannot use exits 78, no active external driver
 * within the driver wait exits 1, both before anything starts. Then the money schema ({@link ProjectorSchema}): the packaged
 * migrations the database does not record yet are applied; a database that disagrees with this jar refuses the start
 * (exit 78). Resumable purely from the Postgres high-water: safe to kill and restart at any time. One projector writes
 * one database: before the schema it takes the database's writer lock, and a second one waits for it at most
 * {@link PostgresMoneyJournalStore#WRITER_WAIT_MS}, then exits 1 naming the holder. Exit 1 is restarted by the units, so a
 * second projector is a standby that takes over when the first is gone.
 */
public final class ProjectorMain {

    /** The lifecycle's name: its log lines and thread names. */
    static final String NAME = "money-projector";
    /** Bound on the agent's stop after the stop cause, below the lifecycle's default 4 s shutdown timeout. */
    private static final long AGENT_JOIN_MS = 3_000;
    /** The core session's stop, which runs beside the agent's: what is left of it once the agent is down. */
    private static final long CORE_JOIN_MS = 500;

    public static void main(final String[] args) {
        // First: every line this process writes starts with its time (ISO-8601, UTC, milliseconds).
        com.openexchange.cluster.LogTimestamps.install();
        // Then, before the lifecycle: a deployment written for the retired names refuses before any setting is read.
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-projector.jar");
        // First, before any thread starts (as the engines): owns the SIGTERM hook and parses its settings; a refused
        // one exits 78 with its one line before anything starts.
        final EngineLifecycle lifecycle = com.openexchange.core.config.LifecycleSettings.install(NAME,
                System.out::println, System.out::println);
        try {
            run(lifecycle);
        } catch (final Throwable t) {
            // The money schema refused (the database and this jar disagree, or the database refused a migration):
            // exit 78 with its one line, never restarted (the first recorded stop wins, so startupFailed keeps 78).
            if (t instanceof ProjectorSchema.Refused refused) {
                lifecycle.fatal(refused.exitCode(), refused.getMessage());
            } else if (t instanceof SettingRefused refused) {
                // an invalid setting: exit 78 with its one line, never restarted
                lifecycle.fatal(refused.exitCode(), "[PROJECTOR] " + refused.getMessage());
            } else if (t instanceof PostgresMoneyJournalStore.AnotherWriter) {
                // another projector writes this database: exit 1 with its one line; the units start it again
                lifecycle.fatal(EngineLifecycle.EXIT_FATAL, "[PROJECTOR] " + t.getMessage());
                lifecycle.finish();
                return;
            }
            // No active external driver within the wait, an unreachable Postgres: exit 1.
            lifecycle.startupFailed(t);
        }
    }

    private static void run(final EngineLifecycle lifecycle) {
        // The settings first, before anything starts: an invalid value (PROJECTOR_IDLE_MODE, PROJECTOR_DRIVER_MODE, a
        // number that does not parse, an unreadable secret file) refuses the start with exit 78.
        final ProjectorCatalog catalog = SettingRefused.read(ProjectorCatalog::fromEnv);
        final ProjectorConfig config = SettingRefused.read(ProjectorConfig::fromEnv);
        final ProjectorDriver driverSettings = SettingRefused.read(ProjectorDriver::fromEnv);
        final ProjectorIdle.Mode idleMode = SettingRefused.read(ProjectorIdle::fromEnv);
        final CoreSessionSettings coreSettings = SettingRefused.read(CoreSessionSettings::fromEnv);
        final boolean external = driverSettings.mode == ProjectorDriver.Mode.EXTERNAL;
        System.out.println("[PROJECTOR] driver mode " + driverSettings);
        System.out.println("[PROJECTOR] idle mode " + idleMode.name().toLowerCase(java.util.Locale.ROOT) + " ("
                + ProjectorIdle.MODE_ENV + ")" + (external ? ": agent and archive clients (the external driver is not ours)"
                : ": agent, archive clients and the embedded driver"));
        if (external) {
            driverSettings.awaitExternalDriver(lifecycle::stopRequested);
            System.out.println("[PROJECTOR] external media driver active at " + driverSettings.aeronDir);
        }
        final ProjectorState state = new ProjectorState();

        // Balances are money: Postgres being reachable is a hard boot dependency (the pool itself is
        // lazy, but a bad URL/credential should fail loudly rather than idle-park pretending health).
        final HikariDataSource dataSource = new HikariDataSource(poolConfig(config));
        final PostgresMoneyJournalStore store = new PostgresMoneyJournalStore(dataSource);
        // The writer lock before the schema: a second projector changes nothing in a database the first one writes.
        // The money schema before anything reads or writes it: the packaged migrations the database does not record
        // yet, under the appliers' advisory lock (ProjectorSchema). A disagreement refuses the start (exit 78).
        try {
            store.awaitWriter(lifecycle::stopRequested);
        } catch (final java.sql.SQLException e) {
            dataSource.close();
            throw new IllegalStateException("writer lock: no connection to " + config.postgresUrl + ": " + e, e);
        } catch (final RuntimeException e) {
            dataSource.close();
            throw e;
        }
        try (java.sql.Connection connection = schemaConnection(config)) {
            ProjectorSchema.migrate(connection, ProjectorSchema.packaged(), System.out::println);
            catalog.bind(connection);
            state.genesisId = catalog.genesisId();
        } catch (final java.sql.SQLException e) {
            store.close();
            dataSource.close();
            throw new IllegalStateException("money schema: no connection to " + config.postgresUrl + ": " + e, e);
        } catch (final RuntimeException e) {
            store.close();
            dataSource.close();
            throw e;
        }
        MediaDriver driver = null;
        ProjectorMetricsServer metricsServer = null;
        Thread thread = null;
        ProjectorAgent agent = null;
        CoreSession coreSession = null;
        Thread coreThread = null;
        try {
            // Embedded: the projector's own driver, closed below. External: none; the aeronmd is not ours to close,
            // and each epoch's archive client connects to it at AERON_DIR.
            driver = external ? null : MediaDriver.launch(ProjectorIdle.applyTo(new MediaDriver.Context()
                    .aeronDirectoryName("/dev/shm/aeron-projector-" + ProcessHandle.current().pid())
                    .threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true), idleMode));
            final String aeronDirectoryName = external ? driverSettings.aeronDir : driver.aeronDirectoryName();

            // The archive clients' errors go to the lifecycle, as the engines' do. With an external
            // driver, driver loss halts at once with 1 (143 when a SIGTERM stop is in progress), on the client's own
            // thread before it unmaps the CnC; Aeron's default handler would print "exiting client" and
            // Runtime.exit(-1) (status 255) through the shutdown path, the race behind the ME SIGSEGV.
            final ErrorHandler aeronErrors = t -> {
                System.err.println("[PROJECTOR] Aeron error: " + t);
                lifecycle.onError(t, external);
            };
            agent = new ProjectorAgent(config, aeronDirectoryName, state, store, aeronErrors, idleMode)
                    .onAnotherWriter(reason -> lifecycle.fatal(EngineLifecycle.EXIT_FATAL, "[PROJECTOR] " + reason));
            thread = new Thread(agent, "money-projector");
            thread.setDaemon(false);
            thread.start();

            // Its own thread: the projection never waits for the core, and a parked projector still answers a check.
            coreSession = new CoreSession(coreSettings, config.localHost, aeronDirectoryName, state,
                    store::highestBefore, aeronErrors);
            coreThread = new Thread(coreSession, "money-projector-core");
            coreThread.setDaemon(true);
            coreThread.start();

            metricsServer = new ProjectorMetricsServer(state);
            try {
                metricsServer.start(config.metricsPort);
            } catch (IOException e) {
                throw new IllegalStateException("failed to start projector metrics server on port "
                        + config.metricsPort, e);
            }

            // Park until a stop cause: SIGTERM (the lifecycle's JVM hook), a fatal fault. A projector halted on a
            // gap keeps serving /health (halted=true). No agrona ShutdownSignalBarrier (its static hook
            // waited for a close() nobody called, docker killed the JVM at 10 s, 137).
            lifecycle.awaitStop();
        } finally {
            close(coreSession, coreThread, agent, thread, metricsServer, driver, store, dataSource);
        }
        // SIGTERM: returns, and the JVM exits with the signal's status (143). A fatal fault: halts with its status.
        lifecycle.finish();
    }

    /** The agent's reads: a server or a network that stops answering ends them, as it ends the writer's session. */
    static HikariConfig poolConfig(final ProjectorConfig config) {
        final HikariConfig c = new HikariConfig();
        c.setJdbcUrl(config.postgresUrl);
        c.setUsername(config.postgresUser);
        c.setPassword(config.postgresPassword);
        c.setMaximumPoolSize(5);
        c.setMinimumIdle(1);
        c.setConnectionTimeout(5000);
        c.setPoolName("projector-pg");
        c.setDataSourceProperties(WriterSession.limits());
        c.setConnectionInitSql(WriterSession.STATEMENT_TIMEOUT);
        return c;
    }

    /** A connection of its own for the schema, without the agent's limits: a migration may run as long as it needs. */
    static java.sql.Connection schemaConnection(final ProjectorConfig config) throws java.sql.SQLException {
        final java.util.Properties p = new java.util.Properties();
        p.setProperty("user", config.postgresUser);
        p.setProperty("password", config.postgresPassword);
        p.setProperty("ApplicationName", "money-projector schema, process " + ProcessHandle.current().pid());
        p.setProperty("connectTimeout", "5");
        p.setProperty("tcpKeepAlive", "true");
        return java.sql.DriverManager.getConnection(config.postgresUrl, p);
    }

    private static void close(final CoreSession coreSession, final Thread coreThread, final ProjectorAgent agent, final Thread thread, final ProjectorMetricsServer metricsServer,
                              final MediaDriver driver, final PostgresMoneyJournalStore store,
                              final HikariDataSource dataSource) {
        if (coreSession != null) {
            coreSession.stop();
            coreThread.interrupt();
        }
        if (agent != null) {
            agent.stop();
            // Wakes the agent out of a blocking archive connect (AeronArchive.connect waits up to its message
            // timeout per endpoint and honours only an interrupt) or a backoff sleep. A flush cut short rolls
            // back; the projector resumes from the Postgres high-water.
            thread.interrupt();
            try {
                thread.join(AGENT_JOIN_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (coreThread != null) {
            try {
                coreThread.join(CORE_JOIN_MS); // before the driver its client runs on
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (metricsServer != null) {
            metricsServer.stop();
        }
        CloseHelper.quietClose(driver);
        store.close();
        dataSource.close();
    }

    private ProjectorMain() {
    }
}
