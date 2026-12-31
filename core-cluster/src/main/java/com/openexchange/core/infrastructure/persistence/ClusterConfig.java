// SPDX-License-Identifier: Apache-2.0
/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.SnapshotModeCounters;
import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.member.MemberShadowHousekeeping;
import io.aeron.CommonContext;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.MaxMulticastFlowControlSupplier;
import io.aeron.driver.ThreadingMode;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.NoOpLock;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import com.openexchange.core.infrastructure.TransportConfig;

/**
 * Cluster configuration builder (Real Logic Aeron sample, forked for the core). Directory
 * names are isolated with an {@code -core-} / {@code aeron-core-} prefix so the core's embedded
 * driver and state never collide with the co-resident matching engine. The member's embedded
 * driver and archive use the configured threading mode. Idle strategies are set independently.
 */
public final class ClusterConfig {

    /** Ports per node when several members share a host; zero by default now (see ClusterPorts). */
    public static final int PORTS_PER_NODE = com.openexchange.cluster.ClusterPorts.SHARED_HOST_STRIDE;
    public static final int ARCHIVE_CONTROL_PORT_OFFSET =
            com.openexchange.cluster.ClusterPorts.ARCHIVE_CONTROL_OFFSET;
    public static final int CLIENT_FACING_PORT_OFFSET =
            com.openexchange.cluster.ClusterPorts.CLIENT_FACING_OFFSET;
    public static final int MEMBER_FACING_PORT_OFFSET =
            com.openexchange.cluster.ClusterPorts.MEMBER_FACING_OFFSET;
    public static final int LOG_PORT_OFFSET = com.openexchange.cluster.ClusterPorts.LOG_OFFSET;
    public static final int TRANSFER_PORT_OFFSET =
            com.openexchange.cluster.ClusterPorts.TRANSFER_OFFSET;
    public static final String ARCHIVE_SUB_DIR =
            com.openexchange.core.infrastructure.InfrastructureConstants.ARCHIVE_SUB_DIR;
    public static final String CLUSTER_SUB_DIR = "cluster";

    private final int memberId;
    private final String ingressHostname;
    private final String clusterHostname;
    private final MediaDriver.Context mediaDriverContext;
    private final Archive.Context archiveContext;
    private final AeronArchive.Context aeronArchiveContext;
    private final ConsensusModule.Context consensusModuleContext;
    private final List<ClusteredServiceContainer.Context> clusteredServiceContexts;
    /** The member version every context carries ({@link #memberCompat}); {@link CoreMemberCompat#own()} by default. */
    private com.openexchange.cluster.MemberCompat memberCompat = CoreMemberCompat.own();
    /**
     * What a refusal by the validator does. Fail closed until the node installs the lifecycle's exit 78 (or a rig its
     * explicit test refusal): {@code NOT_INSTALLED} refuses every version.
     */
    private com.openexchange.cluster.MemberCompat.Refusal memberCompatRefusal =
            com.openexchange.cluster.MemberCompat.NOT_INSTALLED;
    private ClusteredService clusteredService;
    private com.openexchange.cluster.auth.ClusterCredentials peerCredentials;

    ClusterConfig(
            final int memberId,
            final String ingressHostname,
            final String clusterHostname,
            final MediaDriver.Context mediaDriverContext,
            final Archive.Context archiveContext,
            final AeronArchive.Context aeronArchiveContext,
            final ConsensusModule.Context consensusModuleContext,
            final List<ClusteredServiceContainer.Context> clusteredServiceContexts) {
        this.memberId = memberId;
        this.ingressHostname = ingressHostname;
        this.clusterHostname = clusterHostname;
        this.mediaDriverContext = mediaDriverContext;
        this.archiveContext = archiveContext;
        this.aeronArchiveContext = aeronArchiveContext;
        this.consensusModuleContext = consensusModuleContext;
        this.clusteredServiceContexts = clusteredServiceContexts;
    }

    /**
     * The channel the clients inside this process use to talk to the member's own archive, one publication each way per
     * client. A log buffer is three terms, and the archive client opens these sparse: a page of /dev/shm is allocated
     * when a message is first written to it and stays allocated, charged to the member that wrote it. With a 16m term
     * each of the files filled up to 48 MiB over hours of control traffic; with 256k it ends at 768 KiB. The largest
     * message is term / 8 = 32 KiB, above any recording descriptor; a listing that is larger than the window (term / 2)
     * waits for the reader and goes on.
     */
    static final String LOCAL_CONTROL_CHANNEL = "aeron:ipc?term-length=256k";

    /**
     * How often the archive pings each control session (Aeron's default is 1 s). The archive ends a session whose window
     * is full of unread responses, and a ping is 64 bytes of it: with 256k a client that never reads lasts 2048 pings, 34
     * minutes at the default and 85 days at an hour. A client in another process brings its own response channel; with
     * Aeron's default 64k term it holds 512 pings, about 21 days at an hour. That is the second line; the first is that
     * every client reads its responses or is closed. A client that is gone does not wait for a ping, the archive checks the connection on every
     * duty cycle. A client that is alive but no longer reads (a stuck reader on another host as well) keeps its session
     * until its window is full; a replay it started is not held by that, a replay ends with its own subscriber.
     */
    static final long SESSION_LIVENESS_CHECK_INTERVAL_NS = java.util.concurrent.TimeUnit.HOURS.toNanos(1);

    /**
     * The channel a member replicates the log of the leader and its snapshots over. The leader's archive opens one
     * publication on it per attempt, with the log's term length: three terms of 64m, and its driver writes to every page
     * of them before anything is sent, unless the channel says sparse. A follower gives an attempt up when the log has not
     * advanced within the leader heartbeat timeout. On a busy host these buffers used up most of that time, and every
     * attempt given up left the leader's driver more of them to write, so two followers could fail for minutes. Sparse, a
     * page is written when the replay reaches it. The follower's own buffer of the replication and the live log's
     * buffers are written in full as before.
     */
    static String replicationChannel(final String hostname) {
        return "aeron:udp?endpoint=" + hostname + ":0|sparse=true";
    }

    /**
     * @param env the lookup of the member's credential ({@code CORE_AUTH_CREDENTIAL}): {@code System::getenv} in
     *            production, a map of its own for an in-process test member; a set {@code -Dcore.auth.credential} is
     *            refused either way
     */
    public static ClusterConfig create(
            final java.util.function.Function<String, String> env,
            final int startingMemberId,
            final int memberId,
            final List<String> ingressHostnames,
            final List<String> clusterHostnames,
            final int portBase,
            final File parentDir,
            final ClusteredService clusteredService,
            final ClusteredService... additionalServices) {
        if (memberId < startingMemberId || (startingMemberId + ingressHostnames.size()) <= memberId) {
            throw new IllegalArgumentException(
                    "memberId=" + memberId + " is invalid, should be " + startingMemberId +
                            " <= memberId < " + startingMemberId + ingressHostnames.size());
        }
        // The cluster time unit (CLUSTER_TIME_UNIT, no default): the one source of the consensus module's clock. A
        // missing or misspelled value, us (this build has no microsecond clock) or -Daeron.cluster.clock refuses here
        // (exit 78) before any Aeron component.
        final com.openexchange.cluster.time.ClusterTimeUnitSetting timeUnit =
                com.openexchange.cluster.time.ClusterTimeUnitSetting.fromEnv();
        // CORE_MAX_CLIENT_SESSIONS, no default: a missing or out-of-range value refuses here (exit 78) as well.
        final int maxClientSessions = maxClientSessions(
                com.openexchange.core.infrastructure.TransportConfig.settingFromEnv(MAX_CLIENT_SESSIONS_SETTING));
        // The node-local key table (CORE_AUTH_KEYS from env only), parsed once: a malformed table or a set
        // -Dcore.auth.keys refuses the boot before any launch (exit 78; the message never carries a value). Then this
        // member's own credential (CORE_AUTH_CREDENTIAL from env only, class REPLICA, required, a key of that table):
        // what it presents to its peers' archives. Unset, another class, not in the table or a set
        // -Dcore.auth.credential refuses the boot (an IllegalArgumentException: exit 78 in the node's settings phase);
        // the message never carries the secret.
        final com.openexchange.cluster.auth.AuthKeyTable authKeys;
        try {
            authKeys = com.openexchange.cluster.auth.AuthKeyTable.fromEnvironment(
                    com.openexchange.core.auth.CoreAuth.POLICY, java.util.Objects.requireNonNull(env, "env"));
        } catch (final IllegalStateException setProperty) {
            // no cause; the kit's fixed text names the property and the variable, never a value
            throw new IllegalArgumentException(setProperty.getMessage());
        }
        com.openexchange.core.auth.CoreAuth.requirePriceKeysOfTheirOwn(authKeys,
                env.apply(com.openexchange.core.auth.CoreAuth.POLICY.keysEnv()));
        final com.openexchange.cluster.auth.ClusterCredentials peerCredentials =
                com.openexchange.core.auth.CoreAuth.requireMemberCredential(
                        java.util.Objects.requireNonNull(env, "env"), authKeys);

        final String clusterMembers = clusterMembers(startingMemberId, ingressHostnames, clusterHostnames, portBase);

        // Media driver dir (term buffers / IPC counters): a member started by AeronCluster replaces this with its
        // required AERON_DIR (aeronDirectoryName); only in-process rigs keep this name under Aeron's directory. Term
        // buffers are transport-only, ephemeral by design: losing them on restart is expected and harmless. Do NOT
        // redirect this one to durable storage; it is NOT the money record.
        final String aeronDirName = CommonContext.getAeronDirectoryName() + "-core-" + memberId + "-driver";
        // Cluster/archive state dir (the money ledger's consensus snapshot + log, set via #baseDir):
        // THIS is the thing that must survive a power loss. See AeronCluster.getBaseDir/BASE_DIR (env
        // override) and AeronCluster.pathLooksEphemeral (the tmpfs startup warning).
        final File baseDir = new File(parentDir, "aeron-core-" + memberId);

        final String ingressHostname = ingressHostnames.get(memberId - startingMemberId);
        final String hostname = clusterHostnames.get(memberId - startingMemberId);

        final TransportConfig.DriverThreading threading = TransportConfig.driverThreading(env);
        final MediaDriver.Context mediaDriverContext = new MediaDriver.Context()
                .aeronDirectoryName(aeronDirName)
                .threadingMode(ThreadingMode.valueOf(threading.name()))
                .termBufferSparseFile(false)
                .conductorIdleStrategy(new org.agrona.concurrent.BusySpinIdleStrategy())
                .senderIdleStrategy(new org.agrona.concurrent.BusySpinIdleStrategy())
                .receiverIdleStrategy(new org.agrona.concurrent.BusySpinIdleStrategy())
                .sharedIdleStrategy(new org.agrona.concurrent.BusySpinIdleStrategy())
                // the log does not wait for its slowest follower: one that falls behind catches up from the leader's archive
                .multicastFlowControlSupplier(new MaxMulticastFlowControlSupplier())
                .publicationTermBufferLength(16 * 1024 * 1024)
                .ipcTermBufferLength(16 * 1024 * 1024)
                .socketSndbufLength(4 * 1024 * 1024)
                .socketRcvbufLength(4 * 1024 * 1024)
                .timerIntervalNs(1_000_000)
                .clientLivenessTimeoutNs(10_000_000_000L)
                // How long a reader that must not hold the others back (tether=false) may stand at the end of its window,
                // and when it gets its image again: the same as in the properties of an external media driver.
                .untetheredWindowLimitTimeoutNs(100_000_000)
                .untetheredRestingTimeoutNs(100_000_000)
                .nakUnicastDelayNs(100_000)
                .nakMulticastMaxBackoffNs(1_000_000)
                .retransmitUnicastDelayNs(100_000);

        // The client this member's archive opens to a peer's archive for every replication (log catch-up, snapshot
        // replication): it presents this member's REPLICA credential.
        final AeronArchive.Context replicationArchiveContext = new AeronArchive.Context()
                .controlResponseChannel("aeron:udp?endpoint=" + hostname + ":0")
                .credentialsSupplier(peerCredentials.archiveSupplier());

        final CoreArchiveAccess access = new CoreArchiveAccess(authKeys,
                env.apply(com.openexchange.core.auth.CoreAuth.POLICY.keysEnv()), env.apply("CORE_ARCHIVE_READER_KEY_IDS"));
        final Archive.Context archiveContext = new Archive.Context()
                .authenticatorSupplier(() -> access)
                .authorisationServiceSupplier(() -> access::allowed)
                .aeronDirectoryName(aeronDirName)
                .archiveDir(new File(baseDir, ARCHIVE_SUB_DIR))
                .controlChannel(udpChannel(memberId, hostname, portBase))
                .archiveClientContext(replicationArchiveContext)
                .localControlChannel(LOCAL_CONTROL_CHANNEL)
                .sessionLivenessCheckIntervalNs(SESSION_LIVENESS_CHECK_INTERVAL_NS)
                .replicationChannel("aeron:udp?endpoint=" + hostname + ":0")
                .recordingEventsEnabled(false)
                // Archive has no separate network mode.
                .threadingMode(threading == TransportConfig.DriverThreading.DEDICATED
                        ? ArchiveThreadingMode.DEDICATED : ArchiveThreadingMode.SHARED)
                .catalogCapacity(1024 * 1024)
                // ARCHIVE_SEGMENT_LENGTH (default max(64m, log term)); the boot guard refused a bad value already
                .segmentFileLength(
                        com.openexchange.core.infrastructure.TransportConfig.ArchiveSegment.fromEnv().lengthInt())
                .maxConcurrentRecordings(10)
                // CORE_ARCHIVE_MAX_CONCURRENT_REPLAYS (default 10): readers of the journals replay from this archive.
                // The default here; the node applies its parsed setting with #archiveReplayCap (one parse per node).
                .maxConcurrentReplays(com.openexchange.core.infrastructure.journal.OrderJournalSettings.defaults()
                        .maxConcurrentReplays());

        final AeronArchive.Context aeronArchiveContext = new AeronArchive.Context()
                .credentialsSupplier(access.owner())
                .lock(NoOpLock.INSTANCE)
                .controlRequestChannel(archiveContext.localControlChannel())
                .controlRequestStreamId(archiveContext.localControlStreamId())
                .controlResponseChannel(archiveContext.localControlChannel())
                .aeronDirectoryName(aeronDirName);

        // Snapshot IPC channel term-length is configurable (TRANSPORT_SNAPSHOT_TERM_LENGTH):
        // 64m = a 192MB buffer per snapshot in /dev/shm, which on a co-located box exhausts
        // the archive and fails snapshots (nothing prunes, the log grows). Default stays 64m.
        final String snapshotChannel = "aeron:ipc?term-length="
                + com.openexchange.core.infrastructure.TransportConfig.snapshotTermLength();

        final ConsensusModule.Context consensusModuleContext = new ConsensusModule.Context()
                .clusterMemberId(memberId)
                .clusterMembers(clusterMembers)
                .clusterDir(new File(baseDir, CLUSTER_SUB_DIR))
                .archiveContext(aeronArchiveContext.clone())
                .serviceCount(1 + additionalServices.length)
                .acceptStandbySnapshots(false)
                .replicationChannel(replicationChannel(hostname))
                .snapshotChannel(snapshotChannel)
                // TRANSPORT_CONSENSUS_TERM_LENGTH (default 1m): Aeron's default consensus channel names no term, so it
                // took the driver's 16m (two publications and two images of 48 MB per member of three)
                .consensusChannel(com.openexchange.cluster.ConsensusChannel.parse(
                        com.openexchange.core.infrastructure.TransportConfig::settingFromEnv).uri())
                .idleStrategySupplier(org.agrona.concurrent.BusySpinIdleStrategy::new)
                .logFragmentLimit(64)
                .wheelTickResolutionNs(1_000_000)
                .ticksPerWheel(1024)
                .maxConcurrentSessions(maxClientSessions)
                // The clock of the configured unit; the service binds the unit the log reports and cross-checks it.
                .clusterClock(timeUnit.newClock());
        // Every session authenticates against the node-local key table (CORE_AUTH_KEYS); the minted principal rides
        // the SessionOpen log event to every member. An unset table rejects every session, loudly, by design. The one
        // kit copy of the authenticator with the core policy (classes 1..7, users=* or an id list; a malformed table fails the boot), and a bound on
        // a pending login that outlives the session timeout.
        // The table and the member credential were parsed above, before any context.
        final var ingressKeys = authKeys.withoutKey(com.openexchange.core.auth.CoreAuth.MONEY_READER_ID);
        consensusModuleContext.authenticatorSupplier(() -> com.openexchange.cluster.auth.ClusterAuthenticator.forSessions(
                ingressKeys,
                com.openexchange.cluster.auth.ClusterAuthenticator.DEFAULT_MAX_PENDING,
                () -> com.openexchange.cluster.auth.ClusterAuthenticator.backupWindowMsFor(
                        consensusModuleContext.sessionTimeoutNs())));
        // Only REPLICA may BackupQuery; HeartbeatRequest and StandbySnapshot are denied
        // for every class. ONE instance: Aeron calls the supplier once per consensus module and the service exports
        // this instance's denial counters (core_backup_queries_denied_total).
        final com.openexchange.cluster.auth.ClassAuthorisationService authorisation =
                com.openexchange.core.auth.CoreAuth.authorisationService();
        consensusModuleContext.authorisationServiceSupplier(() -> authorisation);

        if (clusteredService instanceof CoreClusteredService engineService) {
            // The probe port follows the member ports' rule; a CORE_NODE_PORT that disagrees refuses the boot here,
            // before any Aeron component exists.
            engineService.nodeEndpointPort(nodeEndpointPort(memberId, portBase));
            engineService.memberId(memberId);
            engineService.readinessConsensus(consensusModuleContext);
            engineService.sessionAuthorisation(authorisation);
            engineService.clusterTimeUnit(timeUnit);
            engineService.ownArchiveId(archiveContext::archiveId); // set when the archive is launched, before the service
            // the retention floor's read of the leader's log start, the shadow puller (startup and running) and the
            // leader's remote floor: built here around this member's REPLICA credential; the service gets the readers
            engineService.peerArchiveReaders(peerArchiveReaders(peerCredentials.archiveSupplier()));
        }

        final List<ClusteredServiceContainer.Context> serviceContexts = new ArrayList<>();

        final ClusteredServiceContainer.Context clusteredServiceContext = new ClusteredServiceContainer.Context()
                .aeronDirectoryName(aeronDirName)
                .archiveContext(aeronArchiveContext.clone())
                .clusterDir(new File(baseDir, CLUSTER_SUB_DIR))
                .clusteredService(clusteredService)
                .serviceId(0)
                .idleStrategySupplier(org.agrona.concurrent.BusySpinIdleStrategy::new)
                .snapshotDurationThresholdNs(5_000_000_000L)
                .snapshotChannel(snapshotChannel);
        serviceContexts.add(clusteredServiceContext);

        for (int i = 0; i < additionalServices.length; i++) {
            final ClusteredServiceContainer.Context additionalServiceContext = new ClusteredServiceContainer.Context()
                    .aeronDirectoryName(aeronDirName)
                    .archiveContext(aeronArchiveContext.clone())
                    .clusterDir(new File(baseDir, CLUSTER_SUB_DIR))
                    .clusteredService(additionalServices[i])
                    .serviceId(i + 1)
                    .idleStrategySupplier(org.agrona.concurrent.BusySpinIdleStrategy::new)
                    .snapshotDurationThresholdNs(5_000_000_000L)
                    .snapshotChannel(snapshotChannel);
            serviceContexts.add(additionalServiceContext);
        }

        final ClusterConfig config = new ClusterConfig(
                memberId, ingressHostname, hostname, mediaDriverContext, archiveContext,
                aeronArchiveContext, consensusModuleContext, serviceContexts);
        config.clusteredService = clusteredService;
        config.peerCredentials = peerCredentials;
        config.applyMemberCompat();
        return config;
    }

    /**
     * This member's REPLICA credential ({@code CORE_AUTH_CREDENTIAL}), presented to its peers' archives: replication,
     * the boot's peer log-start read, the catch-up watchdog, the retention floor, the shadow puller and remote floor.
     */
    public com.openexchange.cluster.auth.ClusterCredentials peerCredentials() {
        return peerCredentials;
    }

    /**
     * The member version and what a refusal does (S4 R-A3): the consensus module and every service container carry
     * {@code own}'s app version and one kit validator (one instance, so the {@code member-compat.seen} file in the
     * cluster directory has one writer per process). The node passes {@code MemberCompat.fatalOnRefusal} (exit
     * 78 for its own log or snapshot, 1 for what another member sends); rigs may pass their own. Applied again by
     * {@link #baseDir}, so the validator's file follows the final directory.
     */
    public void memberCompat(final com.openexchange.cluster.MemberCompat own,
                             final com.openexchange.cluster.MemberCompat.Refusal onRefusal) {
        this.memberCompat = java.util.Objects.requireNonNull(own, "own");
        this.memberCompatRefusal = java.util.Objects.requireNonNull(onRefusal, "onRefusal");
        applyMemberCompat();
    }

    public com.openexchange.cluster.MemberCompat memberCompat() {
        return memberCompat;
    }

    private void applyMemberCompat() {
        com.openexchange.cluster.MemberCompat.install(consensusModuleContext, clusteredServiceContexts, memberCompat,
                memberCompatRefusal);
        if (clusteredService instanceof CoreClusteredService engineService) {
            // /ready reports the version the validator uses (compat=), never what a launcher asked for
            engineService.memberCompat(memberCompat);
        }
    }

    /** The readers of a peer's archive, each presenting {@code credentials} (this member's REPLICA credential). */
    static CoreClusteredService.PeerArchiveReaders peerArchiveReaders(
            final io.aeron.security.CredentialsSupplier credentials) {
        java.util.Objects.requireNonNull(credentials, "credentials");
        return new CoreClusteredService.PeerArchiveReaders() {
            @Override
            public com.openexchange.cluster.SnapshotLogPruner retentionFloor(
                    final com.openexchange.cluster.SnapshotLogPruner pruner,
                    final com.openexchange.cluster.ClusterMemberPositions positions,
                    final java.util.function.BooleanSupplier isLeader) {
                return pruner.reportWatermark(positions, isLeader, credentials);
            }

            @Override
            public MemberShadowHousekeeping shadowHousekeeping(
                    final File clusterDir, final io.aeron.archive.client.AeronArchive.Context archiveContext,
                    final int clusterId, final SnapshotModeSettings settings,
                    final SnapshotModeCounters snapshotModeCounters,
                    final com.openexchange.cluster.shadow.ShadowCounters shadowCounters,
                    final com.openexchange.cluster.shadow.ShadowVerdicts verdicts,
                    final com.openexchange.cluster.shadow.ShadowHousekeeping.Counters counters,
                    final java.util.function.LongSupplier genesisId, final org.agrona.ErrorHandler fatalErrors,
                    final com.openexchange.cluster.shadow.ShadowPullSettings pullSettings, final String responseHost,
                    final java.util.function.BooleanSupplier leaderNow, final String pullerThreadName) {
                return new MemberShadowHousekeeping(CoreMemberShadowEngine.INSTANCE, clusterDir, archiveContext, clusterId, settings,
                        snapshotModeCounters, shadowCounters, verdicts, counters, genesisId, fatalErrors, pullSettings,
                        responseHost, credentials, leaderNow, pullerThreadName);
            }

            @Override
            public ShadowRestore.StartupPull startupPull(
                    final com.openexchange.cluster.shadow.ShadowPullSettings settings, final String responseHost,
                    final java.util.function.BooleanSupplier leaderNow,
                    final java.util.function.Consumer<String> status,
                    final java.util.function.Consumer<com.openexchange.cluster.shadow.ShadowPuller> created) {
                return new ShadowRestore.StartupPull(settings, responseHost, credentials, leaderNow, status, created);
            }
        };
    }

    /**
     * The member's layout with its state directory ({@code BASE_DIR}): the archive and the cluster directory under it.
     * There is no fallback directory: the caller names it.
     */
    public static ClusterConfig create(
            final java.util.function.Function<String, String> env,
            final int nodeId,
            final List<String> ingressHostnames,
            final List<String> clusterHostnames,
            final int portBase,
            final File stateDir,
            final ClusteredService clusteredService,
            final ClusteredService... additionalServices) {
        final ClusterConfig config = create(env, 0, nodeId, ingressHostnames, clusterHostnames, portBase,
                java.util.Objects.requireNonNull(stateDir, "stateDir"), clusteredService, additionalServices);
        config.baseDir(stateDir);
        return config;
    }

    public static ClusterConfig create(
            final java.util.function.Function<String, String> env,
            final int nodeId,
            final List<String> hostnames,
            final int portBase,
            final File stateDir,
            final ClusteredService clusteredService) {
        return create(env, nodeId, hostnames, hostnames, portBase, stateDir, clusteredService);
    }

    /**
     * The archive's replay cap ({@code CORE_ARCHIVE_MAX_CONCURRENT_REPLAYS}) from the node's parsed order journal settings:
     * the same instance the order journal and {@code /health} report, so the cap and its report cannot disagree.
     */
    public void archiveReplayCap(final com.openexchange.core.infrastructure.journal.OrderJournalSettings settings) {
        this.archiveContext.maxConcurrentReplays(settings.maxConcurrentReplays());
    }

    public void errorHandler(final ErrorHandler errorHandler) {
        this.mediaDriverContext.errorHandler(errorHandler);
        this.archiveContext.errorHandler(errorHandler);
        this.aeronArchiveContext.errorHandler(errorHandler);
        this.consensusModuleContext.errorHandler(errorHandler);
        this.clusteredServiceContexts.forEach((ctx) -> ctx.errorHandler(errorHandler));
    }

    /** The threads of every agent the contexts launch. */
    public void agentThreads(final java.util.concurrent.ThreadFactory agentThreads) {
        this.mediaDriverContext.conductorThreadFactory(agentThreads).senderThreadFactory(agentThreads)
                .receiverThreadFactory(agentThreads).sharedThreadFactory(agentThreads)
                .sharedNetworkThreadFactory(agentThreads).nativeResourceAgentThreadFactory(agentThreads);
        this.archiveContext.threadFactory(agentThreads).recorderThreadFactory(agentThreads)
                .replayerThreadFactory(agentThreads);
        this.consensusModuleContext.threadFactory(agentThreads);
        this.clusteredServiceContexts.forEach((ctx) -> ctx.threadFactory(agentThreads));
    }

    /** The same idle strategies for every agent of the member: driver (embedded mode only), archive, consensus, services. */
    public void idleStrategySupplier(final java.util.function.Supplier<org.agrona.concurrent.IdleStrategy> supplier) {
        idleStrategySupplier(supplier, supplier);
    }

    /** As above, with the archive's own supplier ({@link TransportConfig#archiveIdleStrategySupplier()}). */
    public void idleStrategySupplier(final java.util.function.Supplier<org.agrona.concurrent.IdleStrategy> supplier,
                                     final java.util.function.Supplier<org.agrona.concurrent.IdleStrategy> archive) {
        this.mediaDriverContext
                .conductorIdleStrategy(supplier.get())
                .senderIdleStrategy(supplier.get())
                .receiverIdleStrategy(supplier.get())
                .sharedIdleStrategy(supplier.get());
        this.archiveContext
                .idleStrategySupplier(archive::get)
                .recorderIdleStrategySupplier(archive::get)
                .replayerIdleStrategySupplier(archive::get);
        this.consensusModuleContext.idleStrategySupplier(supplier::get);
        this.clusteredServiceContexts.forEach((ctx) -> ctx.idleStrategySupplier(supplier::get));
    }

    public void aeronDirectoryName(final String aeronDir) {
        this.mediaDriverContext.aeronDirectoryName(aeronDir);
        this.archiveContext.aeronDirectoryName(aeronDir);
        this.aeronArchiveContext.aeronDirectoryName(aeronDir);
        this.consensusModuleContext.aeronDirectoryName(aeronDir);
        this.clusteredServiceContexts.forEach(ctx -> ctx.aeronDirectoryName(aeronDir));
    }

    public void baseDir(final File baseDir) {
        this.archiveContext.archiveDir(new File(baseDir, ARCHIVE_SUB_DIR));
        this.consensusModuleContext.clusterDir(new File(baseDir, CLUSTER_SUB_DIR));
        this.clusteredServiceContexts.forEach((ctx) -> ctx.clusterDir(new File(baseDir, CLUSTER_SUB_DIR)));
        applyMemberCompat();
    }

    /**
     * Refuses boot on any STANDBY_SNAPSHOT state; see {@link StandbySnapshotBootGuard}. The guard
     * ({@link StubModeBootGuard}, the 3.5 settings and the floor precondition) runs earlier, in {@code AeronCluster.run} before the
     * service is constructed, because the service is built from the settings it parses; both run before any Aeron
     * component.
     */
    public void enforceBootGuards() {
        StandbySnapshotBootGuard.enforce(consensusModuleContext);
    }

    public MediaDriver.Context mediaDriverContext() {
        return mediaDriverContext;
    }

    public Archive.Context archiveContext() {
        return archiveContext;
    }

    public AeronArchive.Context aeronArchiveContext() {
        return aeronArchiveContext;
    }

    public ConsensusModule.Context consensusModuleContext() {
        return consensusModuleContext;
    }

    public ClusteredServiceContainer.Context clusteredServiceContext() {
        return clusteredServiceContexts.get(0);
    }

    public List<ClusteredServiceContainer.Context> clusteredServiceContexts() {
        return clusteredServiceContexts;
    }

    public int memberId() {
        return memberId;
    }

    public String ingressHostname() {
        return ingressHostname;
    }

    public String clusterHostname() {
        return clusterHostname;
    }

    public static String clusterMembers(
            final List<String> ingressHostnames, final List<String> clusterHostnames, final int portBase) {
        return clusterMembers(0, ingressHostnames, clusterHostnames, portBase);
    }

    public static String clusterMembers(
            final int startingMemberId,
            final List<String> ingressHostnames,
            final List<String> clusterHostnames,
            final int portBase) {
        if (ingressHostnames.size() != clusterHostnames.size()) {
            throw new IllegalArgumentException("ingressHostnames and clusterHostnames must be the same size");
        }

        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < ingressHostnames.size(); i++) {
            final int memberId = i + startingMemberId;
            sb.append(memberId);
            sb.append(',').append(endpoint(memberId, ingressHostnames.get(i), portBase, CLIENT_FACING_PORT_OFFSET));
            sb.append(',').append(endpoint(memberId, clusterHostnames.get(i), portBase, MEMBER_FACING_PORT_OFFSET));
            sb.append(',').append(endpoint(memberId, clusterHostnames.get(i), portBase, LOG_PORT_OFFSET));
            sb.append(',').append(endpoint(memberId, clusterHostnames.get(i), portBase, TRANSFER_PORT_OFFSET));
            sb.append(',').append(endpoint(memberId, clusterHostnames.get(i), portBase, ARCHIVE_CONTROL_PORT_OFFSET));
            sb.append('|');
        }

        return sb.toString();
    }

    public static String ingressEndpoints(
            final List<String> hostnames, final int portBase, final int clientFacingPortOffset) {
        return ingressEndpoints(0, hostnames, portBase, clientFacingPortOffset);
    }

    public static String ingressEndpoints(
            final int startingMemberId,
            final List<String> hostnames,
            final int portBase,
            final int clientFacingPortOffset) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < hostnames.size(); i++) {
            final int memberId = i + startingMemberId;
            sb.append(memberId).append('=');
            sb.append(hostnames.get(i)).append(':').append(calculatePort(memberId, portBase, clientFacingPortOffset));
            sb.append(',');
        }
        sb.setLength(sb.length() - 1);
        return sb.toString();
    }

    /**
     * One copy of the arithmetic, in cluster-kit, because every client of the core derives these same
     * numbers independently. By default every member listens on the SAME ports;
     * {@code CLUSTER_PORT_STRIDE=100} restores the several-members-per-host layout.
     */
    public static int calculatePort(final int nodeId, final int portBase, final int offset) {
        return com.openexchange.cluster.ClusterPorts.port(nodeId, portBase, offset);
    }

    /** {@code CORE_NODE_PORT} (env, then {@code core.node.port}): accepted only when it names the computed port. */
    public static final String NODE_PORT_SETTING = "CORE_NODE_PORT";

    /**
     * How many client sessions the consensus module holds at once, the ones still connecting included; the leader
     * refuses the next one. Every process that speaks to the core holds one: gateway, forwarder, bridge, projector,
     * price sender, treasury client, operator tool. A process that died without a close keeps its session until the
     * session timeout ({@code InfrastructureConstants.SESSION_TIMEOUT_NS}, 10 s), so a restart of everything needs
     * twice that number for a moment.
     */
    public static final String MAX_CLIENT_SESSIONS_SETTING = "CORE_MAX_CLIENT_SESSIONS";
    /** One process of each kind, doubled for the reconnect. */
    static final int MIN_CLIENT_SESSIONS = 16;
    /** The leader maps an egress publication per session: 12 MB each at the 4m term the clients ask for, 12 GB here. */
    static final int MAX_CLIENT_SESSIONS = 1024;

    /** The {@link #MAX_CLIENT_SESSIONS_SETTING} value; there is no default. */
    static int maxClientSessions(final String raw) {
        final String range = " (" + MIN_CLIENT_SESSIONS + ".." + MAX_CLIENT_SESSIONS + ")";
        if (raw == null) {
            throw new IllegalArgumentException(MAX_CLIENT_SESSIONS_SETTING + " is required" + range);
        }
        final int n = com.openexchange.core.config.IntegerSetting.parseInt(MAX_CLIENT_SESSIONS_SETTING, raw);
        if (n < MIN_CLIENT_SESSIONS || n > MAX_CLIENT_SESSIONS) {
            throw new IllegalArgumentException(MAX_CLIENT_SESSIONS_SETTING + "=" + n + ": out of range" + range);
        }
        return n;
    }

    /**
     * The member's probe and metrics port: {@code portBase + nodeId x CLUSTER_PORT_STRIDE + 6} (kit
     * {@code ClusterPorts.NODE_ENDPOINT_OFFSET}), the same on every host at the default stride. {@code CORE_NODE_PORT}
     * may repeat it and nothing else.
     *
     * @throws IllegalArgumentException when {@code CORE_NODE_PORT} is not a number or names another port
     */
    public static int nodeEndpointPort(final int nodeId, final int portBase) {
        String override = System.getenv(NODE_PORT_SETTING);
        if (override == null || override.isBlank()) {
            override = System.getProperty("core.node.port");
        }
        return com.openexchange.cluster.ClusterPorts.nodeEndpointPort(nodeId, portBase, NODE_PORT_SETTING, override);
    }

    private static String udpChannel(final int nodeId, final String hostname, final int portBase) {
        final int port = calculatePort(nodeId, portBase, ClusterConfig.ARCHIVE_CONTROL_PORT_OFFSET);
        return "aeron:udp?endpoint=" + hostname + ":" + port;
    }

    private static String endpoint(final int nodeId, final String hostname, final int portBase, final int portOffset) {
        return hostname + ":" + calculatePort(nodeId, portBase, portOffset);
    }
}
