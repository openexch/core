// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.Logger;
import com.openexchange.core.infrastructure.TransportConfig;
import com.openexchange.core.infrastructure.TransportConfig.DriverMode;
import io.aeron.archive.Archive;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.ClusteredServiceContainer;
import com.openexchange.cluster.AgentExit;
import com.openexchange.cluster.EngineLifecycle;
import com.openexchange.cluster.RepeatedErrorLog;
import com.openexchange.core.config.SettingRefused;
import org.agrona.ErrorHandler;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Core cluster node bootstrap. Wires a media driver (embedded by default) + archive +
 * consensus module + {@link CoreClusteredService} container on core-isolated ports/dirs. {@code CLUSTER_NODE},
 * {@code CLUSTER_ADDRESSES}, {@code CLUSTER_PORT_BASE} and {@code BASE_DIR} are all required and read once by
 * {@link ClusterMembership}: a missing or malformed one exits 78.
 * Idle mode defaults to BACKOFF (see {@code TransportConfig}) so the core does not busy-spin on a shared
 * box.
 */
public final class AeronCluster {

    private static final Logger log = Logger.getLogger(AeronCluster.class);
    public static final AtomicLong AERON_ERROR_COUNT = new AtomicLong();
    /** What clients sent and this member refused or could not read: never an error of the member. */
    static final ClientInputErrors CLIENT_INPUT_ERRORS = new ClientInputErrors(line -> log.info("%s", line));
    /** Exit status of the hot-loop fail-fast (distinct from the lifecycle's fatal 1). */
    static final int EXIT_HOT_LOOP = 2;
    /** See {@link IdenticalErrorStreak}: the hot-loop fail-fast the ME has had since match#35. */
    private static final int IDENTICAL_ERROR_EXIT_THRESHOLD = 200;
    private static final IdenticalErrorStreak IDENTICAL_ERRORS = new IdenticalErrorStreak(IDENTICAL_ERROR_EXIT_THRESHOLD);
    /** An error whose text changes each time, or that others come in between of; the streak does not see it. */
    static final RepeatedErrorLoop ERROR_LOOP = new RepeatedErrorLoop();

    /**
     * Loud startup warning when the resolved cluster/archive state dir (the money ledger's snapshot +
     * log, see {@link ClusterConfig#baseDir}) lands on a tmpfs mount: a power loss wipes it. This is
     * distinct from the media-driver dir (term buffers), which is fine on tmpfs by design: see the
     * comment at {@link ClusterConfig#create}.
     */
    static final String TMPFS_STATE_WARNING =
            "CORE STATE ON TMPFS: the money ledger will not survive power loss; "
                    + "set BASE_DIR to a disk path for anything beyond dev";

    /**
     * Runs the node until it stops, then exits through the kit's {@link EngineLifecycle} (the same code
     * the ME runs): a fatal fault or a failed start exits non-zero, SIGTERM closes within
     * {@code ENGINE_SHUTDOWN_TIMEOUT_MS}, a cluster termination exits 1 (the units restart it).
     * Never returns normally while the node is running.
     */
    public AeronCluster() {
        // A fault goes to the log at ERROR; that a watchdog was armed, and with which bounds, is information.
        final EngineLifecycle lifecycle = com.openexchange.core.config.LifecycleSettings.installMember("Core node", msg -> log.error("%s", msg),
                msg -> log.info("%s", msg));
        try {
            run(lifecycle);
        } catch (final Throwable t) {
            if (t instanceof com.openexchange.cluster.ArchiveBoot.Refused refused) {
                // An archive refusal (a setting of the profile, or what is on disk): exit 78 with its one line, reason
                // and manual step. Nothing on disk was changed. The first recorded stop wins, so startupFailed below
                // prints the trace and keeps 78.
                lifecycle.fatal(refused.exitCode(), refused.line());
            } else if (t instanceof StandbySnapshotBootGuard.Refused refused
                    && refused.exitCode() == EngineLifecycle.EXIT_CONFIG) {
                // a refused setting of the boot guard (CORE BOOT GUARD, already printed): exit 78, never restarted
                lifecycle.fatal(refused.exitCode(), refused.getMessage());
            } else if (t instanceof ClusterMembership.Refused refused) {
                // CLUSTER_NODE / CLUSTER_ADDRESSES / CLUSTER_PORT_BASE / BASE_DIR missing, ambiguous or malformed:
                // exit 78, never restarted
                lifecycle.fatal(refused.exitCode(), refused.line());
            } else if (t instanceof com.openexchange.core.config.SettingRefused refused) {
                // a setting of the settings phase malformed, missing or ambiguous: exit 78 with its one line, never
                // restarted
                lifecycle.fatal(refused.exitCode(), "[CORE] " + refused.getMessage());
            } else if (t instanceof com.openexchange.cluster.time.ClusterTimeUnitSetting.Refused refused) {
                // CLUSTER_TIME_UNIT absent, misspelled or unsupported, or -Daeron.cluster.clock set: exit 78, which
                // the units never restart; the recovery is to set it to the profile's unit.
                lifecycle.fatal(refused.exitCode(), refused.getMessage());
            }
            lifecycle.startupFailed(t);
            return;
        }
        lifecycle.finish();
    }

    /** The lines of the member's Aeron errors: at WARN when Aeron itself calls it a warning. */
    static RepeatedErrorLog errorLog() {
        return new RepeatedErrorLog(line -> log.error("%s", line), line -> log.warn("%s", line));
    }

    /** What every Aeron component of this member reports its errors to. */
    static ErrorHandler errorHandler(final EngineLifecycle lifecycle, final DriverMode driverMode,
                                     final AgentExit agentExit) {
        return errorHandler(lifecycle, driverMode, agentExit, ERROR_LOOP);
    }

    static ErrorHandler errorHandler(final EngineLifecycle lifecycle, final DriverMode driverMode,
                                     final AgentExit agentExit, final RepeatedErrorLoop errorLoop) {
        final RepeatedErrorLog errors = errorLog();
        lifecycle.beforeLastLine(errors::printOpenCounts);
        return (Throwable t) -> {
            // before anything that needs heap: the agent that threw it is gone, whatever caused it
            if (t instanceof Error error) {
                agentExit.end(error);
            }
            // before the streak, so that a client repeating what it sent neither ends the member nor hides a real loop by
            // breaking its streak
            if (CLIENT_INPUT_ERRORS.onError(t)) {
                return;
            }
            errors.onError(AERON_ERROR_COUNT.incrementAndGet(), t);
            // Hot-loop fail-fast: a deterministic apply fault or a broken replay throws the IDENTICAL
            // error on every poll. Exit loudly (the lifecycle closes, then halts with 2) instead of
            // spinning with /ready 503 forever; local state likely needs restore + replay.
            if (IDENTICAL_ERRORS.record(String.valueOf(t))) {
                lifecycle.fatal(EXIT_HOT_LOOP, "FAIL-FAST: " + IDENTICAL_ERROR_EXIT_THRESHOLD
                        + " consecutive identical Aeron errors (hot-loop): " + ClientInputErrors.line(t));
            }
            final RepeatedErrorLoop.Finding loop = errorLoop.onError(t);
            if (loop != null && loop.endsMember()) {
                lifecycle.fatal(EXIT_HOT_LOOP, loop.line());
            } else if (loop != null) {
                log.error("%s", loop.line());
            }
            // A dead external media driver (FATAL AeronException) or an agent that terminated unexpectedly: the
            // lifecycle closes the node and exits 1, never 0, so the process manager restarts a clean node.
            lifecycle.onError(t, driverMode == DriverMode.EXTERNAL);
        };
    }

    private static void run(final EngineLifecycle lifecycle) {
        final ClusterMembership membership = ClusterMembership.fromEnvironment();
        final int portBase = membership.portBase();
        final int nodeId = membership.nodeId();
        final List<String> hostAddresses = membership.hosts();
        // guard row 1 (D1): the 3.5 settings are parsed under the boot guard FIRST, so a bad value is refused with
        // the "CORE BOOT GUARD: " prefix and exit 78 before the service, the journal runtime or any Aeron component
        // exists. The service takes the parsed settings; it never re-reads the environment.
        final SnapshotModeSettings snapshotModeSettings = StubModeBootGuard.enforce();
        // guard row 6: the log channel settings, the driver directory bound and the kernel's grant of the log socket
        // buffers, before any driver is launched or connected (every mode, both driver modes)
        final StubModeBootGuard.Transport transport = StubModeBootGuard.enforceTransport();
        // The settings phase: every setting below is read and checked before anything is launched. An
        // IllegalArgumentException from one is a refused setting (SettingRefused, exit 78); the state of the host is
        // checked after it (boot guards, member compat, the archive boot) and stays exit 1 unless it says otherwise.
        final ElectionTimingSettings electionTiming = SettingRefused.read(ElectionTimingSettings::fromEnv);
        // the kit checks this pair only once the consensus module runs, as a startup failure (exit 1, restarted)
        SettingRefused.check(() -> electionTiming.requireWithinPeerWindow(EngineLifecycle.rejoinPeerWindowMs()));
        final DriverMode driverMode = SettingRefused.read(TransportConfig::driverMode);
        final TransportConfig.IdleMode idleMode = SettingRefused.read(TransportConfig::idleMode);
        final java.util.function.Supplier<org.agrona.concurrent.IdleStrategy> idleStrategies =
                SettingRefused.read(TransportConfig::idleStrategySupplier);
        // AERON_DIR: the member's media driver directory in both driver modes (the aeronmd's, or its own), no default
        final String aeronDir = SettingRefused.read(TransportConfig::aeronDir);
        final String udpChannel = SettingRefused.read(() -> TransportConfig.udpChannel("aeron:udp"));
        final CoreClusteredService coreService = new CoreClusteredService(snapshotModeSettings);
        coreService.externalDriver(driverMode == DriverMode.EXTERNAL);

        // Money journal: the ring is wired onto the engine NOW so the service thread can journal from
        // the first command, replayed or live. Whether it DOES is the cluster's replicated setting,
        // restored from the snapshot or set by a SetMoneyJournal command — never this node's config.
        // The writer thread starts inside the launch path once the media driver + archive are up.
        final com.openexchange.core.infrastructure.journal.MoneyJournalRuntime journalRuntime =
                com.openexchange.core.infrastructure.journal.MoneyJournalRuntime.create(nodeId);
        coreService.setMoneyJournal(journalRuntime.journal());
        coreService.acceptMoneyJournalHole(SettingRefused.read(() ->
                MoneyJournalRestoreRule.parseAccepted(System.getenv(MoneyJournalRestoreRule.ACCEPT_HOLE_ENV))));
        journalRuntime.journal().onStuck(reason -> lifecycle.fatal(EngineLifecycle.EXIT_FATAL, reason));

        // Order journal: on from genesis on every member (no arming command), wired before launch like the money journal;
        // a bad setting refuses boot here, before any Aeron component exists
        final com.openexchange.core.infrastructure.journal.OrderJournalRuntime orderJournalRuntime =
                com.openexchange.core.infrastructure.journal.OrderJournalRuntime.create(nodeId,
                        SettingRefused.read(com.openexchange.core.infrastructure.journal.OrderJournalSettings::fromEnv));
        coreService.setOrderJournal(orderJournalRuntime.journal(), orderJournalRuntime.settings());
        orderJournalRuntime.journal().onStuck(reason -> lifecycle.fatal(EngineLifecycle.EXIT_FATAL, reason));

        // the layout from the settings: CORE_NODE_PORT, TRANSPORT_CONSENSUS_TERM_LENGTH, TRANSPORT_SNAPSHOT_TERM_LENGTH,
        // ARCHIVE_SEGMENT_LENGTH, CLUSTER_TIME_UNIT, the CORE_AUTH_KEYS table and the member's CORE_AUTH_CREDENTIAL
        // (class REPLICA, a key of that table, from the process environment only) are parsed here
        final File resolvedBaseDir = membership.baseDir();
        final ClusterConfig clusterConfig = SettingRefused.read(() -> ClusterConfig.create(System::getenv, nodeId, hostAddresses,
                hostAddresses, portBase, resolvedBaseDir, coreService));
        clusterConfig.aeronDirectoryName(aeronDir);
        // The journal retention settings (JOURNAL_RETENTION_MONEY, _ORDER, the required readers, the poll, the pass
        // budget and the two alarm bounds)
        SettingRefused.check(com.openexchange.core.infrastructure.journal.CoreJournalProfiles::retentionSettings);
        // the archive's replay cap from the settings parsed above, the instance /health reports
        clusterConfig.archiveReplayCap(orderJournalRuntime.settings());

        // guard rows 3 and 5: a pull source list must never name this node's own archive, and a member's archive must
        // be spelled as the members table spells it (the leader-source skip compares text); refused before any launch
        StubModeBootGuard.enforcePullSources(snapshotModeSettings,
                StubModeBootGuard.endpointOf(clusterConfig.archiveContext().controlChannel()),
                StubModeBootGuard.memberArchiveEndpoints(clusterConfig.consensusModuleContext().clusterMembers()));

        if (pathLooksEphemeral(resolvedBaseDir.getAbsolutePath())) {
            log.warn(TMPFS_STATE_WARNING);
        }

        // Aeron writes each distinct error to a buffer of its own before it calls the handler below, and prints what no
        // longer fits, with its stack trace: a client that varies its text could fill the log. The handler logs or
        // counts every error of the member itself, so what Aeron would print is said already.
        System.setProperty(io.aeron.CommonContext.FALLBACK_LOGGER_PROP_NAME, "no_op");
        final AgentExit agentExit = new AgentExit("Core node", lifecycle);
        final com.openexchange.cluster.MemberDroppedEntries dropped = coreService.watchDroppedEntries(
                readiness -> new com.openexchange.cluster.MemberDroppedEntries(
                        clusterConfig.consensusModuleContext().clusterDir(), nodeId, lifecycle, readiness,
                        com.openexchange.cluster.MemberDroppedEntries.others(hostAddresses, nodeId, member ->
                                com.openexchange.cluster.ClusterPorts.nodeEndpointPort(member, portBase, "", null)),
                        AeronCluster::droppedLine));
        clusterConfig.errorHandler(dropped.errorHandler(errorHandler(lifecycle, driverMode, agentExit)));
        clusterConfig.agentThreads(agentExit);

        // Idle strategies for all agents: BACKOFF by default (never busy-spin on a shared box).
        clusterConfig.idleStrategySupplier(idleStrategies, TransportConfig.archiveIdleStrategySupplier());

        clusterConfig.consensusModuleContext().ingressChannel(udpChannel);
        clusterConfig.consensusModuleContext().egressChannel(udpChannel);
        // rcv-wnd, so-rcvbuf and so-sndbuf on the URI: the log image gets them under either driver mode
        clusterConfig.consensusModuleContext().logChannel(transport.log().uri());

        clusterConfig.consensusModuleContext()
                .leaderHeartbeatIntervalNs(electionTiming.heartbeatIntervalNs())
                .leaderHeartbeatTimeoutNs(electionTiming.heartbeatTimeoutNs())
                .electionTimeoutNs(electionTiming.electionTimeoutNs())
                .startupCanvassTimeoutNs(electionTiming.startupCanvassTimeoutNs())
                .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                .sessionTimeoutNs(InfrastructureConstants.SESSION_TIMEOUT_NS);

        // Refuse to boot on standby-snapshot state before any driver/archive/CM thread starts: state of the cluster
        // directory exits 1, the accept-standby-snapshots property (a setting) exits 78.
        clusterConfig.enforceBootGuards();
        // RETENTION_OFFBOX=off with an off-box watermark file in the cluster directory refuses the same way: a
        // setting that was lost must not turn a bounded purge into an unbounded one. So does a limit of the hold below
        // one segment of this archive.
        com.openexchange.cluster.OffBoxWatermark.checkBoot(clusterConfig.consensusModuleContext().clusterDir(),
                clusterConfig.archiveContext().segmentFileLength());
        // S4: the member version on every context with the lifecycle's refusal (exit 78 for this member's own log or
        // snapshot, exit 1 for what another member sends), then the check before the election (Aeron checks only once a
        // leader exists): a build two levels from the level this member last saw stops here, before it can canvass
        final com.openexchange.cluster.MemberCompat own = CoreMemberCompat.own();
        final com.openexchange.cluster.BuildInfo build = com.openexchange.cluster.BuildInfo.of(AeronCluster.class);
        clusterConfig.memberCompat(own, com.openexchange.cluster.MemberCompat.fatalOnRefusal(lifecycle, build));
        com.openexchange.cluster.MemberCompat.bootCheck(lifecycle, clusterConfig.consensusModuleContext().clusterDir(),
                own, build);

        // The archive boot, before anything is launched: the four durability settings of the profile (no default: a
        // missing or malformed one refuses with 78), then the member archive prepared (it also holds both journals):
        // record checksums, the profile's sync level on the archive and the consensus module, the tail repair after a
        // hard stop and the check after a host restart. The boot holds the archive's lock for the life of this process.
        final com.openexchange.cluster.ArchiveDurability durability =
                com.openexchange.cluster.ArchiveDurability.fromEnv();
        final java.util.function.Consumer<String> archiveLog = AeronCluster::archiveLine;
        final CoreArchiveBoot archiveBoot;
        try {
            archiveBoot = CoreArchiveBoot.prepare(clusterConfig, durability, build, archiveLog,
                    driverMode == DriverMode.EXTERNAL
                            ? CoreArchiveBoot.externalDriverPeers(clusterConfig, aeronDir,
                                    archiveLog)
                            : null, driverMode != DriverMode.EXTERNAL);
        } catch (final com.openexchange.cluster.ArchiveBoot.Refused refused) {
            if (!com.openexchange.cluster.MemberDroppedEntries.needsRepair(refused)) {
                throw refused;
            }
            // no good snapshot is left: up, not ready, and out of the cluster until this member is made again
            dropped.holdForRepair(refused, lifecycle, build, CoreArchiveBoot.METRIC_PREFIX, coreService.nodeEndpointPort());
            dropped.close();
            return;
        }
        coreService.archiveBoot(archiveBoot);

        log.info("Core threading: mediaDriver=%s archive=%s",
                driverMode == DriverMode.EXTERNAL ? "external" : clusterConfig.mediaDriverContext().threadingMode(),
                clusterConfig.archiveContext().threadingMode());
        log.info("Core node %d starting: portBase=%d driverMode=%s idle=%s memberCompat=%s %s",
                nodeId, portBase, driverMode, idleMode, own, electionTiming);

        dropped.start();
        try {
            if (driverMode == DriverMode.EXTERNAL) {
                launchWithExternalDriver(clusterConfig, coreService, aeronDir, lifecycle, journalRuntime, orderJournalRuntime,
                        archiveBoot, agentExit);
            } else {
                launchWithEmbeddedDriver(clusterConfig, coreService, lifecycle, journalRuntime, orderJournalRuntime,
                        transport.driverDirActiveMs(), transport.driverTimeouts(), archiveBoot, agentExit);
            }
        } finally {
            dropped.close();
            // after the archive closed: its lock
            archiveBoot.close();
        }
    }

    /**
     * A line of the archive boot: a refusal or a cut after a host restart at ERROR (the cut may have removed log this
     * member had acknowledged, or the end of a journal), everything else as information.
     */
    private static void archiveLine(final String line) {
        if (line.contains(" REFUSED ") || line.contains("[ARCHIVE-HOST-RESTART] CUT ")
                || line.contains(JournalCut.LOG + " CUT ") || line.contains(" CRITICAL: ")) {
            log.error("%s", line);
        } else {
            log.info("%s", line);
        }
    }

    /** A line about dropped entries, of the member's watch or of the archive boot. */
    private static void droppedLine(final String line) {
        if (line.contains("CRITICAL")) {
            log.error("%s", line);
        } else {
            log.info("%s", line);
        }
    }

    private static void launchWithExternalDriver(
            final ClusterConfig clusterConfig, final CoreClusteredService coreService, final String aeronDir,
            final EngineLifecycle lifecycle,
            final com.openexchange.core.infrastructure.journal.MoneyJournalRuntime journalRuntime,
            final com.openexchange.core.infrastructure.journal.OrderJournalRuntime orderJournalRuntime,
            final CoreArchiveBoot archiveBoot, final AgentExit agentExit) {
        log.info("Driver mode EXTERNAL: connecting to media driver at %s", aeronDir);
        final long driverWaitMs = EngineLifecycle.driverWaitMs();
        lifecycle.awaitExternalDriver(aeronDir, driverWaitMs);
        log.info("External media driver detected at %s", aeronDir);

        // The journal writer is an archive CLIENT recording on the node's own archive (no second
        // archive): declared right after the Archive so it outlives the container (the ring keeps
        // draining through service shutdown) but closes before the Archive stops recording.
        try (
                Archive ignored = Archive.launch(clusterConfig.archiveContext());
                com.openexchange.core.infrastructure.journal.MoneyJournalRuntime ignoredJournal =
                        journalRuntime == null ? null
                                : journalRuntime.start(clusterConfig.aeronArchiveContext().clone(),
                                        clusterConfig.archiveContext().errorHandler(), agentExit);
                com.openexchange.core.infrastructure.journal.OrderJournalRuntime ignoredOrderJournal =
                        orderJournalRuntime.start(clusterConfig.aeronArchiveContext().clone(),
                                clusterConfig.archiveContext().errorHandler(), agentExit);
                ConsensusModule ignored1 = watchQuorum(lifecycle, verified(archiveBoot, clusterConfig,
                        ConsensusModule.launch(clusterConfig.consensusModuleContext()
                                .terminationHook(lifecycle::onClusterTermination))), archiveBoot, clusterConfig);
                ClusteredServiceContainer ignored2 = ClusteredServiceContainer.launch(
                        clusterConfig.clusteredServiceContext().terminationHook(lifecycle::onClusterTermination));
                LogRecordingWatchdog ignoredWatchdog = watchLogRecording(lifecycle, clusterConfig, coreService)) {
            lifecycle.awaitStop();
        }
    }

    /** What else may own an embedded member driver's directory (the refusal text). */
    static final String DRIVER_DIR_OTHERS = "another core member's embedded driver or an aeronmd";

    /**
     * The embedded member driver over the kit's directory check: a directory whose driver heartbeat is at most
     * {@code CORE_DRIVER_DIR_ACTIVE_MS} old is a live driver and refuses the boot (exit 1, the directory untouched); a
     * stale one is deleted and recreated. Aeron's {@code dirDeleteOnStart(true)} skipped that liveness check entirely.
     */
    static ClusteredMediaDriver launchEmbeddedDriver(final ClusterConfig clusterConfig, final long driverDirActiveMs,
                                                     final java.util.function.Supplier<ClusteredMediaDriver> launch) {
        final String dir = clusterConfig.mediaDriverContext().aeronDirectoryName();
        try {
            return com.openexchange.cluster.EmbeddedDriverDir.launch(dir, driverDirActiveMs, launch, DRIVER_DIR_OTHERS,
                    "member");
        } catch (final com.openexchange.cluster.EmbeddedDriverDir.LiveDriverException live) {
            final StandbySnapshotBootGuard.Refused refused =
                    new StandbySnapshotBootGuard.Refused(live.getMessage(), live);
            System.err.println(refused.getMessage());
            throw refused;
        }
    }

    private static void launchWithEmbeddedDriver(
            final ClusterConfig clusterConfig, final CoreClusteredService coreService, final EngineLifecycle lifecycle,
            final com.openexchange.core.infrastructure.journal.MoneyJournalRuntime journalRuntime,
            final com.openexchange.core.infrastructure.journal.OrderJournalRuntime orderJournalRuntime,
            final long driverDirActiveMs,
            final TransportConfig.DriverTimeouts driverTimeouts,
            final CoreArchiveBoot archiveBoot, final AgentExit agentExit) {
        try (
                ClusteredMediaDriver ignored = watchQuorum(lifecycle, verified(archiveBoot, clusterConfig,
                        launchEmbeddedDriver(clusterConfig,
                        driverDirActiveMs, () -> ClusteredMediaDriver.launch(
                        embeddedDriverTimeouts(com.openexchange.cluster.EmbeddedDriverDir.guard(
                                        clusterConfig.mediaDriverContext(), driverDirActiveMs), driverTimeouts)
                                .dirDeleteOnShutdown(true)
                                .timerIntervalNs(TimeUnit.MICROSECONDS.toNanos(500))
                                .socketSndbufLength(4 * 1024 * 1024)
                                .socketRcvbufLength(4 * 1024 * 1024)
                                .initialWindowLength(4 * 1024 * 1024)
                                .ipcTermBufferLength(16 * 1024 * 1024)
                                .publicationTermBufferLength(16 * 1024 * 1024)
                                .mtuLength(8192),
                        clusterConfig.archiveContext(),
                        clusterConfig.consensusModuleContext().terminationHook(lifecycle::onClusterTermination)))),
                        archiveBoot, clusterConfig);
                // Journal writer is a driver/archive client: start only after ClusteredMediaDriver
                // is up, and let it outlive the container so the ring drains through shutdown.
                com.openexchange.core.infrastructure.journal.MoneyJournalRuntime ignoredJournal =
                        journalRuntime == null ? null
                                : journalRuntime.start(clusterConfig.aeronArchiveContext().clone(),
                                        clusterConfig.archiveContext().errorHandler(), agentExit);
                com.openexchange.core.infrastructure.journal.OrderJournalRuntime ignoredOrderJournal =
                        orderJournalRuntime.start(clusterConfig.aeronArchiveContext().clone(),
                                clusterConfig.archiveContext().errorHandler(), agentExit);
                ClusteredServiceContainer ignored1 = ClusteredServiceContainer.launch(
                        clusterConfig.clusteredServiceContext().terminationHook(lifecycle::onClusterTermination));
                LogRecordingWatchdog ignoredWatchdog = watchLogRecording(lifecycle, clusterConfig, coreService)) {
            lifecycle.awaitStop();
        }
    }

    /**
     * The embedded driver's client liveness and publication unblock timeouts from their settings
     * ({@code TRANSPORT_DRIVER_CLIENT_LIVENESS_MS}, {@code TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS}). The liveness is
     * also the longest whole-process pause a member survives: past it the member's own clients close themselves.
     */
    static io.aeron.driver.MediaDriver.Context embeddedDriverTimeouts(final io.aeron.driver.MediaDriver.Context context,
                                                                      final TransportConfig.DriverTimeouts timeouts) {
        return context
                .clientLivenessTimeoutNs(TimeUnit.MILLISECONDS.toNanos(timeouts.clientLivenessMs()))
                .publicationUnblockTimeoutNs(TimeUnit.MILLISECONDS.toNanos(timeouts.publicationUnblockMs()));
    }

    /**
     * (R-KIT-Q): the kit's quorum watchdog, started the moment the consensus module has launched (after the
     * external-driver wait, before the service container): exit 1 when no leader is ever known within
     * ENGINE_QUORUM_WAIT_MS. Returns the module so it stays in the try-with-resources.
     */
    private static ConsensusModule watchQuorum(final EngineLifecycle lifecycle, final ConsensusModule module,
                                               final CoreArchiveBoot archiveBoot, final ClusterConfig clusterConfig) {
        // with the member archive: a member that cut its log after a host restart and can no longer catch up exits
        // 78 naming the cut (a restart cannot bring the cut range back); the catch-up watchdog reads the leader's log
        // start presenting this member's REPLICA credential
        lifecycle.watchQuorum(module.context(), archiveBoot.archiveDir(), clusterConfig.peerCredentials().archiveSupplier());
        return module;
    }

    /** Embedded mode: the consensus module inside the clustered media driver. */
    private static ClusteredMediaDriver watchQuorum(final EngineLifecycle lifecycle, final ClusteredMediaDriver driver,
                                                    final CoreArchiveBoot archiveBoot,
                                                    final ClusterConfig clusterConfig) {
        lifecycle.watchQuorum(driver.consensusModule().context(), archiveBoot.archiveDir(),
                clusterConfig.peerCredentials().archiveSupplier());
        return driver;
    }

    /** Started last, so it is closed before anything it reads about. */
    private static LogRecordingWatchdog watchLogRecording(final EngineLifecycle lifecycle,
                                                          final ClusterConfig clusterConfig,
                                                          final CoreClusteredService coreService) {
        final LogRecordingWatchdog watchdog = LogRecordingWatchdog.start(clusterConfig.archiveContext().aeronDirectoryName(),
                clusterConfig.consensusModuleContext().logStreamId(), clusterConfig.archiveContext().archiveId(),
                coreService::leaderCommitPosition,
                reason -> lifecycle.fatal(EngineLifecycle.EXIT_FATAL, reason));
        coreService.logRecording(watchdog);
        return watchdog;
    }

    /**
     * After the member archive and the consensus module launched (external mode: the archive launched just before):
     * the archive boot's post-launch check. A mismatch throws (an engine fault, exit 1); the launched component is
     * closed here and the others by the caller's try-with-resources.
     */
    private static <T extends AutoCloseable> T verified(final CoreArchiveBoot archiveBoot,
                                                        final ClusterConfig clusterConfig, final T launched) {
        try {
            archiveBoot.verifyAfterLaunch(clusterConfig);
        } catch (final RuntimeException e) {
            org.agrona.CloseHelper.quietClose(launched);
            throw e;
        }
        return launched;
    }

    /** {@link StatePaths#looksEphemeral}: the tmpfs startup warning's predicate (kept here for its callers). */
    static boolean pathLooksEphemeral(final String path) {
        return StatePaths.looksEphemeral(path);
    }
}
