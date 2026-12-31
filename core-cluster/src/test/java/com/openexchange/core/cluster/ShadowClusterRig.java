// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.CoreRestoreRig.Listener;
import com.openexchange.core.cluster.CoreRestoreRig.Session;
import com.openexchange.core.cluster.CoreRestoreRig.Tee;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import com.openexchange.core.infrastructure.persistence.ServiceThreadProbes;
import com.openexchange.core.infrastructure.persistence.TestShadowProducer;
import com.openexchange.cluster.ClusterPorts;
import com.openexchange.cluster.testkit.RecordedLog;
import io.aeron.Aeron;
import io.aeron.AeronCounters;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import org.agrona.CloseHelper;
import org.agrona.IoUtil;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersReader;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * The three-member in-process rig of the cluster-level restore tests (contract 11.2, 11.4, 11.11, W4 reuses
 * it). Real {@link CoreClusteredService}s, each on its own embedded media driver, archive and consensus module, node
 * directories that survive a restart ({@link #restart}), the cluster control toggle for snapshots, the producer of
 * contract 11.0 pointed at a member's own archive, and the oracles the drills need (image equality across members,
 * readiness, the {@code [SNAPSHOT]} lines).
 *
 * <p>Only the fork-wide singletons are touched through system properties and restored in {@link #close}: the shared-host
 * port stride, the ephemeral probe port, the snapshot cadence timer (off: every snapshot here is the one a test asked
 * for).</p>
 *
 * <p>One "kill" is {@code close(container); close(driver)}: no JVM shutdown hook and no clean cluster shutdown, but NOT
 * a crash of the service: closing the container runs {@code ClusteredServiceAgent.onClose}, which calls
 * {@code service.onTerminate} (Aeron 1.53.1 {@code ClusteredServiceAgent:209-225}), so the pruner stop, the
 * housekeeping close and the endpoint stop all run. The archive and directories are left as they are at that moment
 * (the pattern of {@code TimerSurvivalClusterTest} and {@code CoreRestoreRig}). Real {@code kill -9} coverage
 * ({@code destroyForcibly} of a child JVM) is {@code ShadowRestoreExternalDriverProcessTest}.</p>
 */
final class ShadowClusterRig implements AutoCloseable {

    static final int MEMBERS = 3;
    static final long ONE = FixedPoint.fromDouble(1.0);
    /** How long a running member's service thread may take to encode an image for a test probe. */
    static final long IMAGE_PROBE_MS = 10_000;
    static final long OP_TIMEOUT_MS = 60_000;
    /**
     * The rigs' convention (fast elections after a leader kill, the production value); a test without leader kills
     * may raise it for its class with a one-line reason. {@code -Dcore.rig.heartbeat.ms} sets the default for a run and
     * every boot logs the value it used.
     */
    static final long DEFAULT_LEADER_HEARTBEAT_TIMEOUT_MS = Long.getLong("core.rig.heartbeat.ms", 1_000);
    static final String SNAPSHOT_TERM_LENGTH_PROPERTY = "transport.snapshot.term.length";
    /**
     * The snapshot publication's term length in the rig. The engine's default is 64m: every snapshot then creates two
     * publications of three 64 MiB terms on each member (the service's and the consensus module's), and the driver
     * writes every page of them before it answers. The consensus module waits for that inside its duty cycle and sends
     * no heartbeat meanwhile. With three members in one JVM that is 1.1 GiB a snapshot: about 350 ms a cycle on a fast
     * machine, past the heartbeat timeout on a CI runner, and the followers call an election. The rig's snapshots are a
     * few hundred bytes; 4m is the term the process tests already run with.
     */
    static final String RIG_SNAPSHOT_TERM_LENGTH = "4m";
    /** The consensus modules' election timeout (fixed here); with the heartbeat timeout, the election window. */
    static final long ELECTION_TIMEOUT_MS = 1_000;
    /**
     * The requestId high word of the rig's deposits: this prefix plus a per-client number (the low word is the
     * correlation id), so two clients of one rig (a reconnected TOOL session restarts its correlation ids at 1) never
     * present the same requestId.
     */
    static final long DEPOSIT_REQUEST_HIGH = 0x5C2DL << 32;
    private static final java.util.concurrent.atomic.AtomicLong NEXT_CLIENT = new java.util.concurrent.atomic.AtomicLong();
    /** The startup canvass at the default heartbeat timeout (a raised one gets twice its own value). */
    private static final long STARTUP_CANVASS_MS = 2_000;
    private static final String INGRESS_CHANNEL = "aeron:udp?term-length=1m|mtu=8192";
    static final long GENESIS = 0x5EEDL;

    /** One member: its service, driver and container, and the directories that outlive a kill. */
    static final class Member {
        final int id;
        final File baseDir;
        final String driverDir;
        CoreClusteredService service;
        ClusterConfig cfg;
        ClusteredMediaDriver driver;
        ClusteredServiceContainer container;
        volatile boolean killed = true;
        int starts;
        /** The settings this member boots with (null: the process environment, as before). */
        com.openexchange.cluster.member.SnapshotModeSettings settings;
        /** Negative-control seams switched on at the next boot ({@code ShadowFaults} field names). */
        String[] faults = new String[0];
        /** (11.6 runtime net): a pruner watermark other than the ShadowFloor at the next boot. */
        java.util.function.LongSupplier watermarkOverride;
        /** Runs on the new service before its ClusterConfig is built (journal sink, fault hooks). */
        java.util.function.Consumer<CoreClusteredService> beforeLaunch;
        /** Runs after the driver, archive and consensus module launched, before the container (AC:208-212). */
        java.util.function.Consumer<Member> beforeContainer;
        /** Runs after ClusterConfig.create and before the launch (wraps the authenticator supplier). */
        java.util.function.Consumer<Member> afterConfig;
        final List<String> halts = new CopyOnWriteArrayList<>();
        private Aeron producerAeron;
        private AeronArchive producerArchive;

        Member(final int id, final File tmp) {
            this.id = id;
            this.baseDir = new File(tmp, "node" + id);
            this.driverDir = new File(tmp, "driver" + id).getAbsolutePath();
        }

        File clusterDir() {
            return cfg.consensusModuleContext().clusterDir();
        }

        File archiveDir() {
            return cfg.archiveContext().archiveDir();
        }

        boolean electionClosed() {
            final io.aeron.Counter state = cfg == null ? null : cfg.consensusModuleContext().electionStateCounter();
            return state != null && !state.isClosed()
                    && io.aeron.cluster.ElectionState.get(state) == io.aeron.cluster.ElectionState.CLOSED;
        }

        Cluster.Role role() {
            if (killed) {
                throw new IllegalStateException("member " + id + " is killed");
            }
            final io.aeron.Counter counter = cfg.consensusModuleContext().clusterNodeRoleCounter();
            return counter == null ? Cluster.Role.FOLLOWER : Cluster.Role.get(counter);
        }

        void closeProducerClients() {
            CloseHelper.quietCloseAll(producerArchive, producerAeron);
            producerArchive = null;
            producerAeron = null;
        }
    }

    /** A client session with its listener; every rig wait pumps all of them so none times out. */
    final class Client {
        /** Deposits between two waits for the followers on a short log: about 14 KiB of log, a multiple of the 5 users. */
        private static final int SHORT_LOG_BATCH = 100;

        final Session session;
        final Listener in;
        long corr = 1;

        Client(final Session session, final Listener in) {
            this.session = session;
            this.in = in;
        }

        void offer(final UnsafeBuffer buf, final int length) {
            CoreRestoreRig.offer(session, buf, length, sessions());
        }

        /**
         * Deposits with identity (a requestId each and the bounded re-offer), switched on per client by
         * {@link #withIdentity()}. Off, a deposit carries no requestId and is offered once, as the rig always did: the
         * requestId table's TTL deadlines keep the cluster's timer and its log moving, which the rows that wait for an
         * image at rest or count frames must not see.
         */
        boolean identity;
        /** This client's requestId high word. */
        final long requestHigh = DEPOSIT_REQUEST_HIGH | NEXT_CLIENT.incrementAndGet();
        /** Deposits offered again with their requestIds (counted after the offer returned a position). */
        int reoffered;
        /** Each deposit's {@code {corr, user}} in offer order (the re-offer source). */
        final List<long[]> depositLog = new ArrayList<>();

        /**
         * {@code n} deposits of {@code ONE} USD to users {@code 1 + i % 5}, then waits for the last ack. With identity
         * ({@link #withIdentity()}) each carries its own requestId ({@link #requestHigh}, the correlation id), and while
         * the last ack is missing the unacked tail is offered again with the same ids, each time no ack arrived for the
         * election window ({@code leaderHeartbeatTimeoutMs + ELECTION_TIMEOUT_MS}) AND the session is connected to the
         * member that is leader now (a re-offer during the election would go to the old leader's publication, which
         * still accepts for a few seconds after that leader died, and be lost). It stops at the last ack or after
         * {@link #REOFFER_TOTAL_MS}. The core answers a deposit it already applied with its stored decision (the replay
         * flag) and credits nothing, so a re-offer never doubles money; an election drops uncommitted ingress, so
         * without it the tail would never be answered.
         *
         * <p>On a {@link #SHORT_LOG_TERM} log it sends in batches below a follower's receiver window (32 KiB) and lets
         * every member read each one before the next: the leader does not wait for a slow follower, and one burst past
         * the window makes a follower on a small machine lose the log for the image timeout (10 s), a snapshot in that
         * time included. {@link #deposits(int, Runnable)} never waits for them.</p>
         */
        void deposits(final int n) {
            if (!logCopied && !SHORT_LOG_TERM.equals(logTermLength)) {
                deposits(n, null);
                return;
            }
            for (int done = 0; done < n; done += SHORT_LOG_BATCH) {
                deposits(Math.min(SHORT_LOG_BATCH, n - done), null);
                awaitFollowersLevel();
            }
        }

        /** This client's deposits carry identity from now on (rows with elections under load). */
        Client withIdentity() {
            identity = true;
            return this;
        }

        private boolean identityOn() {
            return identity && !DEPOSITS_WITHOUT_IDENTITY;
        }

        /** As {@link #deposits(int)}; {@code afterOffer} runs once every deposit was offered (a fault between). */
        void deposits(final int n, final Runnable afterOffer) {
            final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
            final int fromIndex = depositLog.size();
            long last = 0;
            for (int i = 0; i < n; i++) {
                last = corr++;
                final long user = 1 + (i % 5);
                depositLog.add(new long[] {last, user});
                offer(enc.buf, encodeDeposit(enc, last, user));
            }
            if (afterOffer != null) {
                afterOffer.run();
            }
            if (!identityOn()) {
                final long target = last;
                await(() -> !depositsWait(enc) && in.maxDepositAckCorr >= target, OP_TIMEOUT_MS, () -> "deposit ack for corr "
                        + target + " (last " + in.lastDepositAckCorr + "; refused with START_CHECK "
                        + in.waitingDeposits.size() + "; roles " + roles()
                        + ": an election drops uncommitted ingress)");
                return;
            }
            awaitDepositAcks(enc, fromIndex, last);
        }

        /**
         * Offers the last {@code k} deposits again with their requestIds (an ack the client never saw: the deposit was
         * applied) and waits until each of those {@code k} correlation ids is answered; returns how many of them were
         * answered with the replay flag. Counted per correlation id, so a late answer of an earlier election re-offer
         * of the same deposit is not counted twice.
         */
        int reofferLast(final int k) {
            final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
            final java.util.Set<Long> asked = new java.util.HashSet<>();
            final java.util.Set<Long> answered = new java.util.HashSet<>();
            final int[] replays = {0};
            in.depositTap = (corrId, duplicate) -> {
                if (asked.contains(corrId) && answered.add(corrId) && duplicate) {
                    replays[0]++;
                }
            };
            try {
                for (int i = depositLog.size() - k; i < depositLog.size(); i++) {
                    asked.add(depositLog.get(i)[0]);
                }
                for (int i = depositLog.size() - k; i < depositLog.size(); i++) {
                    final long[] d = depositLog.get(i);
                    offer(enc.buf, encodeDeposit(enc, d[0], d[1]));
                    reoffered++;
                }
                await(() -> answered.size() >= k, OP_TIMEOUT_MS, () -> "answers of " + k
                        + " re-offered deposits (" + answered.size() + " answered; roles " + roles() + ")");
                return replays[0];
            } finally {
                in.depositTap = null;
            }
        }

        private int encodeDeposit(final CoreRestoreRig.Encoders enc, final long c, final long user) {
            return REOFFER_WITHOUT_REQUEST_ID || !identityOn()
                    ? enc.deposit(c, user, Asset.USD.id(), ONE)
                    : enc.deposit(c, user, Asset.USD.id(), ONE, requestHigh, c);
        }

        /** The refused ones of this client go out again ({@link CoreRestoreRig.Listener#depositsWait}). */
        private boolean depositsWait(final CoreRestoreRig.Encoders enc) {
            return in.depositsWait(c -> {
                for (int i = depositLog.size() - 1; i >= 0; i--) {
                    final long[] d = depositLog.get(i);
                    if (d[0] == c) {
                        offer(enc.buf, encodeDeposit(enc, d[0], d[1]));
                        return;
                    }
                }
            }, () -> {
                try {
                    passStartCheck(live().get(0));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            });
        }

        private void awaitDepositAcks(final CoreRestoreRig.Encoders enc, final int fromIndex, final long target) {
            final long windowMs = leaderHeartbeatTimeoutMs + ELECTION_TIMEOUT_MS;
            final long[] lastSeen = {in.maxDepositAckCorr};
            final long[] progressAt = {System.currentTimeMillis()};
            final int[] rounds = {0};
            final String[] waiting = {null};
            await(() -> {
                if (depositsWait(enc)) {
                    progressAt[0] = System.currentTimeMillis();
                    return false;
                }
                if (in.maxDepositAckCorr >= target) {
                    return true;
                }
                final long now = System.currentTimeMillis();
                if (in.maxDepositAckCorr != lastSeen[0]) {
                    lastSeen[0] = in.maxDepositAckCorr;
                    progressAt[0] = now;
                    return false;
                }
                if (now - progressAt[0] < windowMs) {
                    return false;
                }
                final String notYet = notConnectedToTheLeader();
                if (notYet != null) {
                    waiting[0] = notYet;
                    return false; // the stall clock keeps running: the re-offer goes out once the session follows
                }
                rounds[0]++;
                int tail = 0;
                for (int i = fromIndex; i < depositLog.size(); i++) {
                    final long[] d = depositLog.get(i);
                    if (d[0] > in.maxDepositAckCorr) {
                        offer(enc.buf, encodeDeposit(enc, d[0], d[1]));
                        reoffered++;
                        tail++;
                    }
                }
                System.out.println("[rig] re-offered the unacked deposit tail (round " + rounds[0] + "): " + tail
                        + " deposits after " + (now - progressAt[0]) + " ms without an ack, the session on leader "
                        + session.client.leaderMemberId() + " term " + session.client.leadershipTermId() + " (roles "
                        + roles() + (waiting[0] == null ? "" : "; waited for: " + waiting[0]) + ")");
                waiting[0] = null;
                progressAt[0] = System.currentTimeMillis();
                return false;
            }, REOFFER_TOTAL_MS, () -> "deposit ack for corr " + target + " (last " + in.maxDepositAckCorr
                    + "; re-offered " + reoffered + " in " + rounds[0] + " rounds within " + REOFFER_TOTAL_MS
                    + " ms (core.rig.reoffer.total.ms); roles " + roles()
                    + (waiting[0] == null ? "" : "; last wait: " + waiting[0])
                    + ": an election drops uncommitted ingress)");
        }

        /**
         * Waits until this session follows the member that leads now (the NewLeaderEvent arrived and the ingress
         * publication to it is connected). Before that an offer goes to the old leader's publication, which still
         * accepts for a while after that member died, and the message is lost.
         */
        void awaitOnTheLeader() {
            await(() -> notConnectedToTheLeader() == null, OP_TIMEOUT_MS,
                    () -> "the session never followed the leader: " + notConnectedToTheLeader());
        }

        /**
         * Null when this session can carry a re-offer: a live member is LEADER, the session's leader is that member
         * (its NewLeaderEvent arrived) and the ingress publication to it is connected. Otherwise why not.
         */
        private String notConnectedToTheLeader() {
            final AeronCluster client = session.client;
            if (client.isClosed()) {
                return "the session is closed";
            }
            Member leader = null;
            for (final Member m : members) {
                if (!m.killed && m.role() == Cluster.Role.LEADER) {
                    leader = m;
                    break;
                }
            }
            if (leader == null) {
                return "no live member is LEADER";
            }
            if (client.leaderMemberId() != leader.id) {
                return "the session still names leader " + client.leaderMemberId() + ", member " + leader.id + " leads";
            }
            final io.aeron.Publication ingress = client.ingressPublication();
            if (ingress == null || !ingress.isConnected()) {
                return "the ingress publication to member " + leader.id + " is not connected";
            }
            return null;
        }
    }

    /**
     * The bound of a deposit wait with identity, re-offers included ({@code -Dcore.rig.reoffer.total.ms}, default
     * {@link #OP_TIMEOUT_MS}).
     */
    static final long REOFFER_TOTAL_MS = Long.getLong("core.rig.reoffer.total.ms", OP_TIMEOUT_MS);

    /** The rig's former deposit helper (no requestId, no re-offer): reproduces the strand of an election. */
    static final boolean DEPOSITS_WITHOUT_IDENTITY =
            "DEPOSITS_WITHOUT_IDENTITY".equals(System.getProperty("core.rig.nc", ""));

    /** Negative control only: the rig's deposits carry no requestId, so a re-offered applied deposit credits again. */
    static final boolean REOFFER_WITHOUT_REQUEST_ID =
            "REOFFER_WITHOUT_REQUEST_ID".equals(System.getProperty("core.rig.nc", ""));

    final int portBase;
    final File tmp;
    final List<String> hosts;
    /** The log channel's term length (a recording's segment can never be smaller than its term). */
    final String logTermLength;
    /** The shortest term Aeron takes: a test uses it to see the log purged after little load. */
    static final String SHORT_LOG_TERM = "64k";
    /** The archive segment length; 0 keeps ClusterConfig's (64 MiB). */
    final int segmentLength;
    /**
     * The consensus modules' leader heartbeat timeout, read at each boot. Three members, their drivers and archives
     * share one JVM: on a loaded runner a pause of about a second right after a snapshot is enough for an election, and
     * an election drops the client ingress the old leader had not committed (a client without identity offers its deposits once).
     */
    long leaderHeartbeatTimeoutMs = DEFAULT_LEADER_HEARTBEAT_TIMEOUT_MS;
    /** Every stderr line that names (the halt texts), recorded like the stdout tee. */
    final Tee errTee;
    /** True when this rig set the snapshot term length (no story had set one), so close() clears it. */
    private final boolean ownsSnapshotTermLength;
    private final PrintStream originalErr;
    final List<Member> members = new ArrayList<>();
    /** D4: the first member's {@code aeron.archive.id}; distinct per rig in one JVM. */
    final long archiveIdBase = NEXT_ARCHIVE_ID_BASE.getAndAdd(16);
    private static final java.util.concurrent.atomic.AtomicLong NEXT_ARCHIVE_ID_BASE =
            new java.util.concurrent.atomic.AtomicLong(10_000);
    final Tee tee;
    private final PrintStream originalOut;
    private final List<Client> clients = new ArrayList<>();
    /** A live copy follows a member's log ({@link #liveLogCopy}): deposits keep the followers level. */
    private boolean logCopied;
    /**
     * Steps run on every iteration of {@link #await} before the clients are polled (an in-JVM load generator's tick, a
     * lag sampler): they run on the thread that polls the clients' egress, so a step and the egress listeners never
     * race. A step must not wait.
     */
    final List<Runnable> duringAwait = new CopyOnWriteArrayList<>();

    ShadowClusterRig(final int portBase, final String name) {
        this(portBase, name, MEMBERS, "1m", 0);
    }

    /**
     * {@code members} members (1 for the single-member rows of 11.3, 11.5, 11.6, 11.10), the log term length
     * and the archive segment length (small segments make a log purge reachable with a few hundred frames).
     */
    ShadowClusterRig(final int portBase, final String name, final int members, final String logTermLength,
                     final int segmentLength) {
        this.portBase = com.openexchange.core.TestPorts.requireRigBase(portBase);
        final List<String> h = new ArrayList<>();
        for (int i = 0; i < members; i++) {
            h.add("localhost");
        }
        this.hosts = List.copyOf(h);
        this.logTermLength = logTermLength;
        this.segmentLength = segmentLength;
        System.setProperty("cluster.port.stride", Integer.toString(ClusterPorts.SHARED_HOST_STRIDE));
        ClusterPorts.resetStrideForTest();
        // the cadence is built in a field initialiser of the service: BEFORE the first service is constructed
        System.setProperty("snapshot.interval.minutes", "0");
        // a story that sets its own snapshot term keeps it
        this.ownsSnapshotTermLength = System.getProperty(SNAPSHOT_TERM_LENGTH_PROPERTY) == null;
        if (ownsSnapshotTermLength) {
            System.setProperty(SNAPSHOT_TERM_LENGTH_PROPERTY, RIG_SNAPSHOT_TERM_LENGTH);
        }
        this.originalOut = System.out;
        this.tee = new Tee(originalOut, "[SNAPSHOT]", "[shadow restore]", "[money journal]", "[JOURNAL-START]");
        System.setOut(tee);
        this.originalErr = System.err;
        this.errTee = new Tee(originalErr, "shadow restore", "SNAPSHOT_MODE", "MONEY JOURNAL HOLE", "order journal hole", "JOURNAL CUT",
                "money journal on this member", "JOURNAL OF ANOTHER HISTORY", "Cluster log must be contiguous", "FATAL JOURNAL START");
        System.setErr(errTee);
        this.tmp = new File(System.getProperty("java.io.tmpdir"), name + "-" + portBase);
        IoUtil.delete(tmp, true);
        for (int i = 0; i < members; i++) {
            this.members.add(new Member(i, tmp));
        }
    }

    // ---------------------------------------------------------------------------------------------- life cycle

    void bootAll() {
        for (final Member m : members) {
            boot(m);
        }
    }

    /**
     * Every member's error handler also appends to {@code <tmpdir>/rig-errors/<rig>-<portBase>/member-<id>.log}, outside
     * the rig's directory (deleted at close), so a failed CI step can collect them.
     */
    static final File ERROR_LOG_ROOT = new File(System.getProperty("java.io.tmpdir"), "rig-errors");

    private static synchronized void appendError(final File log, final Throwable error) {
        log.getParentFile().mkdirs();
        try (PrintStream out = new PrintStream(new java.io.FileOutputStream(log, true), true,
                java.nio.charset.StandardCharsets.UTF_8)) {
            out.println(java.time.Instant.now() + " " + Thread.currentThread().getName());
            error.printStackTrace(out);
        } catch (final java.io.IOException e) {
            System.err.println("[rig] cannot append to " + log + ": " + e);
        }
    }

    void boot(final Member m) {
        m.service = m.settings == null ? new CoreClusteredService() : new CoreClusteredService(m.settings);
        ServiceProbe.swapFailFast(m.service, () -> m.halts.add("failFast at " + System.currentTimeMillis()));
        if (m.faults.length > 0) {
            ServiceProbe.faults(m.service, m.faults);
        }
        if (m.watermarkOverride != null) {
            ServiceProbe.prunerWatermarkOverride(m.service, m.watermarkOverride);
        }
        if (m.beforeLaunch != null) {
            m.beforeLaunch.accept(m.service);
        }
        m.cfg = ClusterConfig.create(TestAuth.memberEnv(), m.id, hosts, hosts, portBase, m.baseDir, m.service);
        m.cfg.memberCompat(m.cfg.memberCompat(), com.openexchange.cluster.MemberCompat.testRefusal("rig"));
        m.cfg.aeronDirectoryName(m.driverDir);
        m.cfg.idleStrategySupplier(BackoffIdleStrategy::new);
        final File errorLog = new File(new File(ERROR_LOG_ROOT, tmp.getName()), "member-" + m.id + ".log");
        m.cfg.errorHandler(error -> {
            error.printStackTrace();
            appendError(errorLog, error);
        });
        System.out.println("[rig] member " + m.id + " boots with leader heartbeat timeout " + leaderHeartbeatTimeoutMs
                + " ms (core.rig.heartbeat.ms default " + DEFAULT_LEADER_HEARTBEAT_TIMEOUT_MS + "), snapshot term "
                + System.getProperty(SNAPSHOT_TERM_LENGTH_PROPERTY));
        m.cfg.consensusModuleContext()
                .ingressChannel(INGRESS_CHANNEL)
                .logChannel("aeron:udp?term-length=" + logTermLength)
                .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                .leaderHeartbeatTimeoutNs(TimeUnit.MILLISECONDS.toNanos(leaderHeartbeatTimeoutMs))
                .electionTimeoutNs(TimeUnit.MILLISECONDS.toNanos(ELECTION_TIMEOUT_MS))
                // Aeron requires the canvass to be at least twice the heartbeat timeout: 2 s at the default
                .startupCanvassTimeoutNs(TimeUnit.MILLISECONDS.toNanos(leaderHeartbeatTimeoutMs
                        * Math.max(2, (STARTUP_CANVASS_MS + leaderHeartbeatTimeoutMs - 1) / leaderHeartbeatTimeoutMs)))
                .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2));
        if (segmentLength > 0) {
            m.cfg.archiveContext().segmentFileLength(segmentLength);
        }
        // D4: one JVM hosts every member, and ShadowRetention keeps one purge owner per archive id per process (C9),
        // so each member's archive gets its own id (production runs one member per process). Stable across restarts
        // of the same member, so a restart re-registers the same id.
        m.cfg.archiveContext().archiveId(archiveIdBase + m.id);
        if (m.afterConfig != null) {
            m.afterConfig.accept(m);
        }
        m.driver = ClusteredMediaDriver.launch(
                m.cfg.mediaDriverContext().dirDeleteOnStart(true).dirDeleteOnShutdown(true).mtuLength(8192),
                m.cfg.archiveContext(), m.cfg.consensusModuleContext());
        if (m.beforeContainer != null) {
            m.beforeContainer.accept(m);
        }
        // the container runs the service through the probe wrapper: a test encodes a running member's image on its
        // service thread (ServiceProbe.imageOnServiceThread), never on its own
        m.container = ClusteredServiceContainer.launch(m.cfg.clusteredServiceContext()
                .clusteredService(ServiceThreadProbes.wrap(m.service)));
        m.killed = false;
        m.starts++;
    }

    /**
     * Abrupt in-process stop: no shutdown hook, no clean cluster shutdown, but closing the container still runs
     * {@code onTerminate} (class Javadoc); the node and archive directories stay as they are.
     */
    void kill(final Member m) {
        m.killed = true;
        m.closeProducerClients();
        CloseHelper.quietClose(m.container);
        CloseHelper.quietClose(m.driver);
        ServiceThreadProbes.forget(m.service);
    }

    void restart(final Member m) {
        if (!m.killed) {
            throw new IllegalStateException("member " + m.id + " is running");
        }
        boot(m);
    }

    @Override
    public void close() {
        printCycleMaxima("at close");
        for (final Client c : clients) {
            CloseHelper.quietClose(c.session.client);
        }
        for (final Member m : members) {
            m.killed = true;
            m.closeProducerClients();
            CloseHelper.quietClose(m.container);
            CloseHelper.quietClose(m.driver);
            ServiceThreadProbes.forget(m.service);
        }
        System.setOut(originalOut);
        System.setErr(originalErr);
        IoUtil.delete(tmp, true);
        com.openexchange.core.KitTestSettings.restore("cluster.port.stride");
        System.clearProperty("core.node.port");
        System.clearProperty("snapshot.interval.minutes");
        if (ownsSnapshotTermLength) {
            System.clearProperty(SNAPSHOT_TERM_LENGTH_PROPERTY);
        }
        ClusterPorts.resetStrideForTest();
    }

    // ---------------------------------------------------------------------------------------------- waiting

    List<Session> sessions() {
        final List<Session> out = new ArrayList<>(clients.size());
        for (final Client c : clients) {
            out.add(c.session);
        }
        return out;
    }

    /** Polls every client (egress and keep-alives) until {@code done}; fails with {@code why} at the deadline. */
    void await(final BooleanSupplier done, final long timeoutMs, final String why) {
        await(done, timeoutMs, () -> why);
    }

    /** As above with the failure text computed at the deadline (the state it reports is the state at failure). */
    void await(final BooleanSupplier done, final long timeoutMs, final java.util.function.Supplier<String> why) {
        final long deadline = System.currentTimeMillis() + timeoutMs;
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        while (!done.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError(why.get());
            }
            for (final Runnable step : duringAwait) {
                step.run();
            }
            int work = 0;
            for (final Client c : clients) {
                work += c.session.poll();
            }
            idle.idle(work);
        }
    }

    void pumpMs(final long ms) {
        final long until = System.currentTimeMillis() + ms;
        await(() -> System.currentTimeMillis() >= until, ms + 1_000, "pump");
    }

    /**
     * Runs {@code work} (offline work that touches no client: a splice, a replay) on its own thread while this
     * thread keeps polling every client. Run inline, work longer than the members' session timeout starves the
     * clients' keep-alives and the members close every session: the next offer on any of them is never accepted.
     */
    <T> T offPollThread(final String what, final long timeoutMs, final java.util.concurrent.Callable<T> work) {
        final java.util.concurrent.FutureTask<T> task = new java.util.concurrent.FutureTask<>(work);
        final Thread t = new Thread(task, "rig-" + what);
        t.setDaemon(true);
        t.start();
        await(task::isDone, timeoutMs, () -> what + " did not finish within " + timeoutMs + " ms");
        try {
            return task.get();
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(what + " interrupted", e);
        } catch (final java.util.concurrent.ExecutionException e) {
            final Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw new IllegalStateException(what + " failed", cause);
        }
    }

    /** Each live member's role, for failure texts. */
    String roles() {
        final StringBuilder sb = new StringBuilder();
        for (final Member m : members) {
            sb.append(sb.length() == 0 ? "" : ", ").append(m.id).append('=')
                    .append(m.killed || m.cfg == null ? "killed" : String.valueOf(m.role()));
        }
        return sb.toString();
    }

    /**
     * Until every live member has finished its election. The leader's role is visible before that, while its followers
     * still join its log. A leader stopped in that moment can leave a follower whose consensus module and service wait
     * for that log without a deadline (Aeron 1.54.3, {@code awaitServicesReady} and {@code awaitImage}): it takes part
     * in no election until it is restarted, so three members with one stopped have no quorum.
     */
    void awaitElectionsClosed() {
        await(() -> {
            for (final Member m : members) {
                if (!m.killed && !m.electionClosed()) {
                    return false;
                }
            }
            return true;
        }, 60_000, () -> "an election did not finish: " + roles());
    }

    Member awaitLeader(final Member except) {
        final Member[] found = new Member[1];
        await(() -> {
            for (final Member m : members) {
                if (!m.killed && (except == null || m.id != except.id) && m.role() == Cluster.Role.LEADER) {
                    found[0] = m;
                    return true;
                }
            }
            return false;
        }, 60_000, "no leader" + (except == null ? "" : " other than member " + except.id));
        return found[0];
    }

    List<Member> live() {
        final List<Member> out = new ArrayList<>();
        for (final Member m : members) {
            if (!m.killed) {
                out.add(m);
            }
        }
        return out;
    }

    /** Live members other than {@code exclude}, leader last. */
    Member followerOtherThan(final Member leader, final Member exclude) {
        for (final Member m : live()) {
            if (m.id != leader.id && (exclude == null || m.id != exclude.id)) {
                return m;
            }
        }
        throw new IllegalStateException("no such follower");
    }

    /** Milliseconds from now until {@code m} reports {@code /ready}. */
    long awaitReady(final Member m, final long timeoutMs) {
        final long t0 = System.nanoTime();
        await(() -> ServiceProbe.ready(m.service), timeoutMs, () -> "member " + m.id + " never became ready: "
                + ServiceProbe.readiness(m.service) + "; halts " + m.halts);
        return (System.nanoTime() - t0) / 1_000_000;
    }

    // ---------------------------------------------------------------------------------------------- clients

    /**
     * The clients' new-leader timeout, 10 s by default. Aeron's own default is 2 x the members' leader heartbeat
     * timeout, 2 s with this rig's 1 s heartbeat timeout: shorter than an election after a leader kill here (heartbeat
     * timeout plus election, measured 2 038..2 320 ms), and on a loaded CI runner a spurious election of a healthy
     * leader ended a client session the same way, so a deposit was never acked. Real clients retry with a request id;
     * the rig's clients keep their sessions across an election instead. {@code Aeron.NULL_VALUE} restores Aeron's
     * default for a test that wants it.
     */
    long clientNewLeaderTimeoutNs = java.util.concurrent.TimeUnit.SECONDS.toNanos(10);

    String ingressEndpoints() {
        final StringBuilder sb = new StringBuilder();
        for (final Member m : members) {
            if (m.killed) {
                continue;
            }
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(m.id).append("=localhost:").append(ClusterConfig.calculatePort(m.id, portBase,
                    ClusterConfig.CLIENT_FACING_PORT_OFFSET));
        }
        return sb.toString();
    }

    /** A session of {@code cls} through the media driver of {@code host} and the live members' ingress endpoints. */
    Client connect(final SessionClass cls, final Member host) throws InterruptedException {
        return connect(cls, host, null);
    }

    /** As above with {@code tap} also receiving every egress frame (decoders the rig listener lacks). */
    Client connect(final SessionClass cls, final Member host, final io.aeron.cluster.client.EgressListener tap)
            throws InterruptedException {
        final Listener in = new Listener();
        final long deadline = System.currentTimeMillis() + 90_000;
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                final AeronCluster client = AeronCluster.connect(new AeronCluster.Context()
                        .credentialsSupplier(TestAuth.credentials(cls))
                        .egressListener(tap == null ? in : new io.aeron.cluster.client.EgressListener() {
                            @Override
                            public void onMessage(final long sid, final long ts, final org.agrona.DirectBuffer buffer,
                                                  final int offset, final int length,
                                                  final io.aeron.logbuffer.Header header) {
                                in.onMessage(sid, ts, buffer, offset, length, header);
                                tap.onMessage(sid, ts, buffer, offset, length, header);
                            }

                            @Override
                            public void onNewLeader(final long sid, final long term, final int leader,
                                                    final String ingress) {
                                in.onNewLeader(sid, term, leader, ingress);
                                tap.onNewLeader(sid, term, leader, ingress);
                            }
                        })
                        .egressChannel("aeron:udp?endpoint=localhost:0")
                        .ingressChannel(INGRESS_CHANNEL)
                        .aeronDirectoryName(host.driverDir)
                        .ingressEndpoints(ingressEndpoints())
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5))
                        .newLeaderTimeoutNs(clientNewLeaderTimeoutNs));
                final Client c = new Client(new Session(client, in), in);
                clients.add(c);
                return c;
            } catch (final RuntimeException e) {
                last = e;
                Thread.sleep(250);
            }
        }
        throw new IllegalStateException("could not connect a " + cls + " session via member " + host.id, last);
    }

    /** {@link CoreRestoreRig#passStartCheck} through the driver of {@code host}. */
    void passStartCheck(final Member host) throws InterruptedException {
        CoreRestoreRig.passStartCheck(host.driverDir, ingressEndpoints());
    }

    /** The same with some of the parts. */
    void passStartCheck(final Member host, final com.openexchange.core.infrastructure.generated.StartCheckPart... parts)
            throws InterruptedException {
        CoreRestoreRig.passStartCheck(host.driverDir, ingressEndpoints(), parts);
    }

    /** {@link CoreRestoreRig#registerServices} through {@code host}, for a story that places orders after a restart. */
    void services(final Member host) throws InterruptedException {
        final Client forwarder = connect(SessionClass.FORWARDER, host);
        final Client bridge = connect(SessionClass.BRIDGE, host);
        CoreRestoreRig.registerServices(forwarder.session, bridge.session, sessions());
    }

    void forget(final Client c) {
        clients.remove(c);
        CloseHelper.quietClose(c.session.client);
    }

    /**
     * Closes every client session. A single-member rig must do this before a kill: the clients ride the
     * member's own media driver, and an Aeron client whose driver dies exits the JVM.
     */
    void forgetAll() {
        for (final Client c : new ArrayList<>(clients)) {
            forget(c);
        }
    }

    /** An archive client of {@code m}'s archive (lazily connected, closed by {@link #kill}). */
    AeronArchive archive(final Member m) {
        return memberArchive(m).archive();
    }

    /** The rig's Aeron client on {@code m}'s driver (lazily connected, closed by {@link #kill}). */
    Aeron aeron(final Member m) {
        return memberArchive(m).aeron();
    }

    /** The start position of {@code m}'s log recording (0 until segments are purged). */
    long logStart(final Member m) {
        return archive(m).getStartPosition(logRecordingId(m));
    }

    /**
     * {@code purgeSegments} of {@code m}'s log recording to {@code newStart} (a segment boundary); returns the start
     * after it. The archive refuses a detach of the segment it is still writing, so this first waits (bounded) until
     * the recording has reached {@code newStart}. The member's own pruner purges to the segment below its snapshot
     * after each snapshot, asynchronously: a start already at or past {@code newStart}, before or during this call,
     * means there is nothing left to detach, and the start is returned as it is.
     */
    long purgeLogTo(final Member m, final long newStart) {
        final long rec = logRecordingId(m);
        final AeronArchive archive = archive(m);
        await(() -> archive.getStartPosition(rec) >= newStart || recordedEnd(archive, rec) >= newStart, OP_TIMEOUT_MS,
                () -> "member " + m.id + " log rec=" + rec + " did not record past the purge boundary " + newStart
                        + " within " + OP_TIMEOUT_MS + " ms (start " + archive.getStartPosition(rec) + ", recorded "
                        + recordedEnd(archive, rec) + ")");
        if (archive.getStartPosition(rec) < newStart) {
            try {
                archive.purgeSegments(rec, newStart);
            } catch (final io.aeron.archive.client.ArchiveException e) {
                if (archive.getStartPosition(rec) < newStart) {
                    throw e;
                }
                System.out.println("[rig] member " + m.id + " log rec=" + rec + ": its own pruner reached " + newStart
                        + " first (" + e.getMessage() + ")");
            }
        }
        return archive.getStartPosition(rec);
    }

    /** The recorded end of {@code rec}: the live recording position, else its stop position. */
    private static long recordedEnd(final AeronArchive archive, final long rec) {
        final long live = archive.getRecordingPosition(rec);
        return live != AeronArchive.NULL_POSITION ? live : archive.getStopPosition(rec);
    }

    // ---------------------------------------------------------------- the event ring and the limits record

    /** The ring capacity {@link #wrapEventRing} records, and the creates it sends: the ring wraps more than once. */
    static final int SMALL_EVENT_RING = 8;
    static final int RING_ORDERS = 20;

    /**
     * The global gate opened, a second limits record (a ring of {@link #SMALL_EVENT_RING}, a 10 min TTL), and
     * {@link #RING_ORDERS} accepted creates from a registered GATEWAY session, one event each: the ring holds the newest
     * {@link #SMALL_EVENT_RING} and has wrapped. Users 1 to 5 must hold USD already (the rig's deposits fund them).
     */
    Client wrapEventRing(final Client admin, final Member host) throws InterruptedException {
        final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
        bindMe(host);
        admin.offer(enc.buf, enc.gateOpen(0x73L));
        await(() -> admin.in.count(f -> f.startsWith("ADMINACK ref=73 result=ACCEPTED")) > 0, OP_TIMEOUT_MS,
                () -> "the ADMIN OPEN must be ACCEPTED; frames " + admin.in.frames);
        final long records = admin.in.count(f -> f.startsWith("ADMINACK ref=77 result=ACCEPTED"));
        admin.offer(enc.buf, enc.limits(0x78L, 2, 600_000L, 900_000L, SMALL_EVENT_RING)); // the ring changes after the opening
        await(() -> admin.in.count(f -> f.startsWith("ADMINACK ref=77 result=ACCEPTED")) > records, OP_TIMEOUT_MS,
                () -> "the second limits record must be ACCEPTED; frames " + admin.in.frames);
        final Client gateway = connect(SessionClass.GATEWAY, host);
        CoreRestoreRig.register(gateway.session, SessionClass.GATEWAY, false, false, sessions());
        final long one = 100_000_000L;
        for (int i = 0; i < RING_ORDERS; i++) {
            gateway.offer(enc.buf, enc.limit(0x5000L + i, 1 + (i % 5), 0x5000L + i, 1, true, one / 10, one,
                    com.openexchange.core.infrastructure.generated.TimeInForce.GTC, 0L));
        }
        await(() -> gateway.in.acks + gateway.in.rejects >= RING_ORDERS, OP_TIMEOUT_MS,
                () -> "every create must be answered: acks " + gateway.in.acks + " rejects " + gateway.in.rejects);
        if (gateway.in.rejects != 0) {
            throw new AssertionError("the ring story needs " + RING_ORDERS + " accepted creates, first reject "
                    + gateway.in.firstReject);
        }
        return gateway;
    }

    private static int templateOf(final String tapped) {
        final String hex = tapped.substring(tapped.lastIndexOf('/') + 1);
        return Integer.parseInt(hex.substring(6, 8) + hex.substring(4, 6), 16);
    }

    /** The tapped frames of the replay reply (115, 116) and the config report (118), in emission order. */
    static List<String> queryReplies(final List<String> tapped) {
        final List<String> out = new ArrayList<>();
        synchronized (tapped) {
            for (final String f : tapped) {
                final int t = templateOf(f);
                if (t == 115 || t == 116 || t == 118) {
                    out.add(f);
                }
            }
        }
        return out;
    }

    /**
     * After a restore: the replay of the wrapped ring (a page, an overrun and a head probe) and the config report are
     * asked once through the log, and every member answers in its own apply (the egress tap sees a follower's frames
     * too). The frames {@code restored} emits must equal, byte for byte, the frames of {@code reference}, a member
     * that never restarted. Fails with {@code replies differ after restore}.
     */
    void assertRepliesEqualAfterRestore(final Member reference, final Member restored, final Client admin, final String label) {
        final List<String> a = ServiceProbe.tapEgress(reference.service);
        final List<String> b = ServiceProbe.tapEgress(restored.service);
        try {
            final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
            admin.offer(enc.buf, enc.orderEvents(0x541L, RING_ORDERS - SMALL_EVENT_RING, 100));
            admin.offer(enc.buf, enc.orderEvents(0x542L, 0, 100));
            admin.offer(enc.buf, enc.orderEvents(0x543L, 0, 0));
            admin.offer(enc.buf, enc.coreConfigRequest(0x561L));
            await(() -> queryReplies(a).size() >= 5 && queryReplies(b).size() >= 5, 30_000,
                    () -> label + ": the reference emitted " + queryReplies(a).size() + " reply frames, the restored member "
                            + queryReplies(b).size());
            pumpMs(200);
        } finally {
            ServiceProbe.untapEgress(reference.service);
            ServiceProbe.untapEgress(restored.service);
        }
        final List<String> ra = queryReplies(a);
        final List<String> rb = queryReplies(b);
        if (!ra.equals(rb)) {
            throw new AssertionError("replies differ after restore (" + label + "): reference " + ra + " restored " + rb);
        }
        int pages = 0;
        int ends = 0;
        int reports = 0;
        for (final String f : ra) {
            final int t = templateOf(f);
            pages += t == 115 ? 1 : 0;
            ends += t == 116 ? 1 : 0;
            reports += t == 118 ? 1 : 0;
        }
        if (pages != 1 || ends != 3 || reports != 1) {
            throw new AssertionError(label + ": expected one page, three terminators and one report, got " + ra);
        }
        // the page carries the whole wrapped ring: header 8, correlation 8, group header 4, then the entries
        final String page = ra.get(0).substring(ra.get(0).lastIndexOf('/') + 1);
        final int entries = (page.length() / 2 - 20)
                / com.openexchange.core.infrastructure.generated.OrderEventsPageDecoder.EventsDecoder.sbeBlockLength();
        if (entries != SMALL_EVENT_RING) {
            throw new AssertionError(label + ": the page holds " + entries + " events, the wrapped ring holds "
                    + SMALL_EVENT_RING);
        }
        System.out.println("[ring] " + label + ": replay and config report byte-equal on member " + reference.id + " and restored "
                + "member " + restored.id + " (" + ra.size() + " frames, " + entries + " events)");
    }

    /** The nonce {@link #adopt} ADOPTs: {@link #GENESIS} unless a re-genesis test sets another. */
    long adoptGenesis = GENESIS;

    /** The genesis: the CoreConfig ADOPT (version 1, behaviour 5), then the limits record; no deposit is taken before both. */
    void adopt(final Client admin) {
        adoptConfig(admin);
        recordLimits(admin, 60_000L, 65_536);
    }

    /** {@link #adopt} with an order request time of ten minutes and a ring of {@code eventRing}. */
    void adopt(final Client admin, final int eventRing) {
        adoptConfig(admin);
        recordLimits(admin, 600_000L, eventRing);
    }

    private void recordLimits(final Client admin, final long orderTtlMs, final int eventRing) {
        final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
        taken(admin, enc.buf, () -> enc.limits(0x77L, 1, orderTtlMs, 900_000L, eventRing), "ADMINACK ref=77 result=",
                "ACCEPTED", () -> "the limits record must be ACCEPTED; frames " + admin.in.frames);
    }

    /**
     * Offers {@code command} until it is answered with {@code result}, again after every 5 s: members that have just
     * started may change their leader once more, and the answer goes with the old one. What the cluster has already is
     * answered DUPLICATE, which counts for a command that was sent again only.
     */
    private void taken(final Client admin, final UnsafeBuffer buf, final java.util.function.IntSupplier command,
                       final String ack, final String result, final java.util.function.Supplier<String> why) {
        admin.offer(buf, command.getAsInt());
        final long[] sent = {System.nanoTime(), 1};
        await(() -> {
            if (admin.in.count(f -> f.startsWith(ack + result)) > 0
                    || sent[1] > 1 && admin.in.count(f -> f.startsWith(ack + "DUPLICATE")) > 0) {
                return true;
            }
            if (System.nanoTime() - sent[0] > 5_000_000_000L
                    && admin.session.client.offer(buf, 0, command.getAsInt()) > 0) {
                sent[0] = System.nanoTime();
                sent[1]++;
                System.out.println("[rig] no answer to " + ack + " in 5 s: sent again (" + sent[1] + ")");
            }
            return false;
        }, OP_TIMEOUT_MS, why);
    }

    /** ADMIN CoreConfig version 1 at behaviour 5 alone: the ADOPT of the genesis nonce (A7); no deposit is taken yet. */
    void adoptConfig(final Client admin) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
        taken(admin, buf, () -> encodeAdopt(buf, adoptGenesis), "ADMINACK ref=70 result=", "ADOPTED",
                () -> "the CoreConfig ADOPT must be acked ADOPTED; frames " + admin.in.frames);
    }

    /**
     * The behaviour-5 bind after {@link #adopt}: a registered BRIDGE session through {@code host} sends the ME's FRESH
     * 68 for {@link #adoptGenesis} and waits for the feed report naming the bound epoch (GLOBAL opens only on a bound
     * epoch). The session stays open and is returned: a BRIDGE identity is exclusive, so a later ME entry rides it. A
     * registered FORWARDER goes with it: without one the global gate closes.
     */
    Client bindMe(final Member host) throws InterruptedException {
        CoreRestoreRig.register(connect(SessionClass.FORWARDER, host).session, SessionClass.FORWARDER, false, false,
                sessions());
        final Client bridge = connect(SessionClass.BRIDGE, host);
        CoreRestoreRig.register(bridge.session, SessionClass.BRIDGE, true, false, sessions());
        CoreRestoreRig.bindMe(bridge.session, adoptGenesis, sessions());
        return bridge;
    }

    /** The ADOPT frame of {@link #adopt} (also offered by the external-driver test's own client). */
    static int encodeAdopt(final UnsafeBuffer buf) {
        return encodeAdopt(buf, GENESIS);
    }

    /** The ADOPT of another genesis nonce, for a re-genesised rig. */
    static int encodeAdopt(final UnsafeBuffer buf, final long genesis) {
        return CoreRestoreRig.Encoders.coreConfig(buf, 0x71L, 1, genesis);
    }

    /**
     * ADMIN SetMoneyJournal(enabled); journaling is replicated state, armed by the log. The command has no
     * ack, so the wait is on every live member's engine.
     */
    void armMoneyJournal(final Client admin) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[256]);
        admin.offer(buf, encodeArmJournal(buf));
        await(() -> live().stream().allMatch(m -> ServiceProbe.journalEnabled(m.service)), OP_TIMEOUT_MS,
                "SetMoneyJournal must reach every live member");
    }

    static int encodeArmJournal(final UnsafeBuffer buf) {
        final com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder e =
                new com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder()
                        .wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder()).correlationId(0x7A1L)
                        .enabled(com.openexchange.core.infrastructure.generated.BoolFlag.TRUE);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    // ---------------------------------------------------------------------------------------------- snapshots

    /** Valid service snapshot entries of {@code m} as {@code {logPosition, recordingId, leadershipTermId}}, oldest first. */
    List<long[]> snapshots(final Member m) {
        final List<long[]> out = new ArrayList<>();
        try (RecordingLog log = new RecordingLog(m.clusterDir(), false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == 0) {
                    out.add(new long[] {e.logPosition, e.recordingId, e.leadershipTermId});
                }
            }
        }
        return out;
    }

    /** {@code {leadershipTermId, termBaseLogPosition, recordingId}} of every term entry of {@code m}. */
    List<long[]> terms(final Member m) {
        final List<long[]> out = new ArrayList<>();
        try (RecordingLog log = new RecordingLog(m.clusterDir(), false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_TERM) {
                    out.add(new long[] {e.leadershipTermId, e.termBaseLogPosition, e.recordingId});
                }
            }
        }
        return out;
    }

    /**
     * The recording id of {@code m}'s log. A member that has just booted has none until it joins its first term, so
     * this waits (bounded) for it. It does not go through {@link #await}, whose {@link #duringAwait} steps call this.
     */
    long logRecordingId(final Member m) {
        final long deadline = System.currentTimeMillis() + OP_TIMEOUT_MS;
        while (true) {
            try (RecordingLog log = new RecordingLog(m.clusterDir(), false)) {
                final long recordingId = log.findLastTermRecordingId();
                if (recordingId != Aeron.NULL_VALUE) {
                    return recordingId;
                }
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("member " + m.id + " has no log recording after " + OP_TIMEOUT_MS + " ms");
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
    }

    /**
     * The cluster control toggle on the leader asks for one snapshot; waits until every live member holds one more valid
     * service snapshot, and returns the new snapshot's log position (the action frame end; equal on all members).
     */
    long snapshotAll() {
        final Member leader = awaitLeader(null);
        final int[] before = new int[members.size()];
        for (final Member m : live()) {
            before[m.id] = snapshots(m).size();
        }
        final AtomicCounter toggle = ClusterControl.findControlToggle(
                leader.cfg.consensusModuleContext().aeron().countersReader(), leader.cfg.consensusModuleContext().clusterId());
        printCycleMaxima("before a snapshot");
        if (!ClusterControl.ToggleState.SNAPSHOT.toggle(toggle)) {
            throw new AssertionError("the SNAPSHOT toggle was not accepted");
        }
        await(() -> {
            for (final Member m : live()) {
                if (snapshots(m).size() <= before[m.id]) {
                    return false;
                }
            }
            return true;
        }, 120_000, "every live member must take the requested snapshot");
        printCycleMaxima("after a snapshot");
        final List<long[]> mine = snapshots(leader);
        return mine.get(mine.size() - 1)[0];
    }

    /**
     * The longest duty cycles each live member has recorded since its boot, in ms (Aeron's own counters): consensus
     * module, service, archive and driver conductor, and the longest snapshot (the whole cluster snapshot, and the
     * service's part). A consensus module cycle at or above the leader heartbeat timeout is a leader that sent no
     * heartbeat for that long: the followers call an election. The values only rise, so the line at close is the worst
     * of the story; the lines around a snapshot show which snapshot raised them.
     */
    void printCycleMaxima(final String when) {
        final StringBuilder line = new StringBuilder("[rig] longest cycles " + when + " (heartbeat timeout "
                + leaderHeartbeatTimeoutMs + " ms):");
        for (final Member m : live()) {
            try {
                final CountersReader counters = m.cfg.consensusModuleContext().aeron().countersReader();
                final long[] ns = new long[5];
                counters.forEach((counterId, typeId, keyBuffer, label) -> {
                    final int slot = switch (typeId) {
                        case AeronCounters.CLUSTER_MAX_CYCLE_TIME_TYPE_ID -> 0;
                        case AeronCounters.CLUSTER_CLUSTERED_SERVICE_MAX_CYCLE_TIME_TYPE_ID -> 1;
                        case AeronCounters.ARCHIVE_MAX_CYCLE_TIME_TYPE_ID -> 2;
                        case AeronCounters.CLUSTER_TOTAL_MAX_SNAPSHOT_DURATION_TYPE_ID -> 3;
                        case AeronCounters.CLUSTERED_SERVICE_MAX_SNAPSHOT_DURATION_TYPE_ID -> 4;
                        default -> -1;
                    };
                    if (slot >= 0) {
                        ns[slot] = Math.max(ns[slot], counters.getCounterValue(counterId));
                    }
                });
                final long conductorNs = counters.getCounterValue(AeronCounters.SYSTEM_COUNTER_ID_CONDUCTOR_MAX_CYCLE_TIME);
                line.append(" member ").append(m.id).append(' ').append(m.role())
                        .append(" consensus=").append(ns[0] / 1_000_000)
                        .append(" service=").append(ns[1] / 1_000_000)
                        .append(" archive=").append(ns[2] / 1_000_000)
                        .append(" conductor=").append(conductorNs / 1_000_000)
                        .append(" snapshot=").append(ns[3] / 1_000_000)
                        .append(" serviceSnapshot=").append(ns[4] / 1_000_000).append(" ms;");
            } catch (final RuntimeException e) {
                line.append(" member ").append(m.id).append(" unreadable (").append(e).append(");");
            }
        }
        System.out.println(line);
    }

    // ---------------------------------------------------------------------------------------------- shadows

    /** The committed frames of {@code m}'s own log recording from position 0 (11.0), bounded by its commit position. */
    RecordedLog captureCommitted(final Member m) {
        final TestShadowProducer.MemberArchive a = memberArchive(m);
        final long recording = logRecordingId(m);
        final long commit = m.cfg.consensusModuleContext().commitPositionCounter().get();
        final long recorded = a.archive().getRecordingPosition(recording);
        final long to = recorded < 0 ? commit : Math.min(commit, recorded);
        return TestShadowProducer.captureLog(a.aeron(), a.archive(), recording, 0, to);
    }

    /**
     * The committed frames of {@code m}'s log in ({@code from}, {@code to}]: {@code from} must be a frame end, and
     * {@code to} is capped at the member's commit and recorded positions.
     */
    RecordedLog captureCommitted(final Member m, final long from, final long to) {
        final TestShadowProducer.MemberArchive a = memberArchive(m);
        final long recording = logRecordingId(m);
        final long commit = m.cfg.consensusModuleContext().commitPositionCounter().get();
        final long recorded = a.archive().getRecordingPosition(recording);
        final long end = Math.min(to, recorded < 0 ? commit : Math.min(commit, recorded));
        return TestShadowProducer.captureLog(a.aeron(), a.archive(), recording, from, end);
    }

    TestShadowProducer producer(final Member m) {
        final TestShadowProducer.MemberArchive a = memberArchive(m);
        return new TestShadowProducer(a.aeron(), a.archive(), m.cfg.consensusModuleContext().clusterId(), m.archiveDir());
    }

    /** {@code m}'s own ALIGNED copy at {@code p}, recorded as its writer records one (it runs no producer here). */
    TestShadowProducer.Written ownShadow(final Member m, final RecordedLog log, final long p) {
        final TestShadowProducer.Written w = producer(m).produce(new TestShadowProducer.Who(
                com.openexchange.cluster.shadow.ProducerKind.FOLLOWER, m.id), log, p);
        if (!w.ok()) {
            throw new AssertionError(w.toString());
        }
        com.openexchange.cluster.shadow.TestOrigins.written(
                com.openexchange.core.infrastructure.persistence.ServiceProbe.shadowOrigins(m.service),
                scan(m).entry(w.recordingId()));
        return w;
    }

    private TestShadowProducer.MemberArchive memberArchive(final Member m) {
        if (m.producerAeron == null) {
            m.producerAeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(m.driverDir));
            m.producerArchive = AeronArchive.connect(m.cfg.aeronArchiveContext().clone().aeron(m.producerAeron)
                    .ownsAeronClient(false));
        }
        return new TestShadowProducer.MemberArchive(m.producerAeron, m.producerArchive);
    }

    /** Every live member has read the log up to the leader's present commit position. */
    void awaitFollowersLevel() {
        final long commit = awaitLeader(null).cfg.consensusModuleContext().commitPositionCounter().get();
        await(() -> live().stream().allMatch(
                        m -> m.cfg.consensusModuleContext().commitPositionCounter().get() >= commit),
                OP_TIMEOUT_MS, "a live member never reached the commit position " + commit);
    }

    /**
     * A live replication of {@code src}'s log recording into {@code dst}'s archive (from 0, following the log); the
     * members' own log purges (the pruner after a snapshot, {@link #purgeLogTo}) never touch it, so
     * {@link #captureCopy} reads the log from 0 at any time. Holds one replay of {@code src}'s archive. Returns the
     * copy's recording id (the active recording on {@code dst} that is neither its own log nor a shadow).
     *
     * <p>The copy ends for good when {@code src}'s log recording stops, which it does when {@code src} loses the
     * leader's log: the leader does not wait for a slow follower. So from here on {@link Client#deposits(int)} lets
     * every member read each batch before the next, as it does on a {@link #SHORT_LOG_TERM} log from the start.
     */
    long liveLogCopy(final Member src, final Member dst) {
        logCopied = true;
        final AeronArchive a = archive(dst);
        final long own = logRecordingId(dst);
        a.replicate(logRecordingId(src), Aeron.NULL_VALUE, AeronArchive.Configuration.controlStreamId(),
                "aeron:udp?endpoint=" + archiveEndpoint(src), null);
        final long[] found = {-1};
        await(() -> {
            a.listRecordings(0, 1_000, (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp,
                                        startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                                        mtuLength, sessionId, streamId, strippedChannel, originalChannel,
                                        sourceIdentity) -> {
                if (recordingId != own && startPosition == 0 && stopPosition == AeronArchive.NULL_POSITION
                        && !originalChannel.contains("alias=oxs.")) {
                    found[0] = recordingId;
                }
            });
            return found[0] >= 0;
        }, 30_000, "the live log copy never appeared on member " + dst.id);
        System.out.println("[rig] live copy of member " + src.id + "'s log on member " + dst.id + ": rec=" + found[0]);
        return found[0];
    }

    /** The log committed on {@code src} read from 0 out of the live copy {@code copy} on {@code dst}. */
    RecordedLog captureCopy(final Member src, final Member dst, final long copy) {
        final long commit = src.cfg.consensusModuleContext().commitPositionCounter().get();
        await(() -> archive(dst).getRecordingPosition(copy) >= commit, 30_000,
                "the live log copy never reached the commit position " + commit);
        return TestShadowProducer.captureLog(aeron(dst), archive(dst), copy, 0, commit);
    }

    // ---------------------------------------------------------------------------------------------- pulls

    /** {@code m}'s archive control endpoint {@code localhost:<p1>} (a pull source entry). */
    String archiveEndpoint(final Member m) {
        return "localhost:" + ClusterConfig.calculatePort(m.id, portBase, ClusterConfig.ARCHIVE_CONTROL_PORT_OFFSET);
    }

    /** The {@code SHADOW_PULL_SOURCES} text naming {@code sources}' archives, in order. */
    String sources(final Member... sources) {
        final StringBuilder sb = new StringBuilder();
        for (final Member m : sources) {
            sb.append(sb.length() == 0 ? "" : ",").append(archiveEndpoint(m));
        }
        return sb.toString();
    }

    /** Shadow-mode settings with {@code extra} on top ({@code Key} name, value pairs). */
    static com.openexchange.cluster.member.SnapshotModeSettings shadowSettings(final String... extra) {
        final java.util.Map<com.openexchange.cluster.member.SnapshotModeSettings.Key, String> m =
                new java.util.HashMap<>();
        m.put(com.openexchange.cluster.member.SnapshotModeSettings.Key.SNAPSHOT_MODE, "shadow");
        // the restore and puller rows stand the test producer in for the follower: the real one is opted in by name
        m.put(com.openexchange.cluster.member.SnapshotModeSettings.Key.SHADOW_PRODUCER, "none");
        for (int i = 0; i < extra.length; i += 2) {
            m.put(com.openexchange.cluster.member.SnapshotModeSettings.Key.valueOf(extra[i]),
                    extra[i + 1]);
        }
        return com.openexchange.cluster.member.SnapshotModeSettings.with(m);
    }

    /** One local catalog scan of {@code m}'s archive (genesis {@link #adoptGenesis}), through the rig's client. */
    com.openexchange.cluster.shadow.ShadowCatalog.Scan scan(final Member m) {
        return new com.openexchange.cluster.shadow.ShadowCatalog(aeron(m), archive(m),
                com.openexchange.core.infrastructure.persistence.CoreLogApplier.ENGINE_ID_CORE,
                m.cfg.consensusModuleContext().clusterId(), adoptGenesis,
                new com.openexchange.cluster.shadow.ShadowVerdicts(),
                com.openexchange.cluster.shadow.ShadowCatalog.DEFAULT_LIST_BATCH,
                org.agrona.concurrent.SystemNanoClock.INSTANCE, TimeUnit.SECONDS.toNanos(30),
                new com.openexchange.cluster.shadow.ShadowCounters()).scan();
    }

    /**
     * Test seam: purges every shadow recording of {@code m}'s archive (a wiped shadow store), stopped ones only. The
     * member's own puller must be closed first or it pulls them back.
     */
    int purgeShadows(final Member m) {
        final List<Long> ids = new ArrayList<>();
        archive(m).listRecordingsForUri(0, 10_000,
                com.openexchange.cluster.shadow.ShadowAlias.prefix(
                        com.openexchange.core.infrastructure.persistence.CoreLogApplier.ENGINE_ID_CORE),
                com.openexchange.cluster.shadow.ShadowAlias.STREAM_ID,
                (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp, startPosition,
                 stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId, streamId,
                 strippedChannel, originalChannel, sourceIdentity) -> {
                    if (stopPosition != AeronArchive.NULL_POSITION) {
                        ids.add(recordingId);
                    }
                });
        for (final long id : ids) {
            // a peer's puller or this member's own deep read may be replaying the recording: retry, bounded
            final long deadline = System.currentTimeMillis() + OP_TIMEOUT_MS;
            while (true) {
                try {
                    archive(m).purgeRecording(id);
                    break;
                } catch (final io.aeron.archive.client.ArchiveException replaying) {
                    if (replaying.errorCode() == io.aeron.archive.client.ArchiveException.UNKNOWN_RECORDING) {
                        // purged between the listing and this call (the member's own puller purges a copy it
                        // refused): gone is what this helper wants
                        break;
                    }
                    if (System.currentTimeMillis() > deadline || replaying.getMessage() == null
                            || !replaying.getMessage().contains("active replay")) {
                        throw replaying;
                    }
                    pumpMs(200);
                }
            }
        }
        return ids.size();
    }

    // ---------------------------------------------------------------------------------------------- oracles

    /**
     * How long an armed capture may see no log frame on either member before the log is taken to be at rest: ten
     * sweep periods ({@code CoreClusteredService.SWEEP_PERIOD_MS}, 100) and two liveness ticks (500).
     */
    static final long CAPTURE_REST_MS = 1_000;

    /**
     * The two members' snapshot images are byte equal at one log position. Each image is read with its log position in
     * one step on its member's service thread ({@link ServiceProbe#positionAndImage}, between applies: an encode from
     * this thread can write into the live engine), and two images are compared only at EQUAL positions: bytes that
     * differ there fail at once with the diff (the money oracle); different positions are not comparable yet.
     *
     * <p>The log of a cluster with live request ids never rests (the leader appends a sweep timer every 100 ms) and an
     * encode takes longer than that, so two independent reads almost never meet at one position. Each round therefore
     * reads both positions, arms the member that is ahead to capture its image right after the first log frame
     * callback past its own position ({@code from}), then arms the other member at the same {@code from}: both apply
     * the same log, so both capture at the same frame. The arm is refused (and the round repeated) only when the
     * member behind overtook the one ahead between the two arms. When neither member sees a frame within
     * {@link #CAPTURE_REST_MS} the log is at rest (no deadline left to sweep, no traffic), and then two plain reads
     * meet at the commit position once both have applied it.</p>
     */
    void awaitImagesEqual(final Member a, final Member b, final long timeoutMs) {
        awaitImagesEqual(a, b, timeoutMs, bytes -> bytes);
    }

    /** As {@link #awaitImagesEqual(Member, Member, long)} with {@code tamperA} applied to a's bytes (a negative control). */
    void awaitImagesEqual(final Member a, final Member b, final long timeoutMs,
                          final java.util.function.UnaryOperator<byte[]> tamperA) {
        final long started = System.currentTimeMillis();
        final long deadline = started + timeoutMs;
        String last = "no read yet";
        int rounds = 0;
        while (true) {
            rounds++;
            try {
                final ServiceThreadProbes.At[] pair = imagesAtOneFrame(a, b, deadline);
                if (pair == null) {
                    last = "round " + rounds + ": no common frame (an arm was overtaken or a member did not reach it)";
                } else if (pair[0].position() != pair[1].position()) {
                    last = "round " + rounds + ": positions " + pair[0].position() + " vs " + pair[1].position();
                } else {
                    final long p = pair[0].position();
                    final byte[] ia = tamperA.apply(pair[0].image());
                    final byte[] ib = pair[1].image();
                    if (!Arrays.equals(ia, ib)) {
                        throw new AssertionError("member " + a.id + " and member " + b.id
                                + " images differ at equal log position " + p + " (sizes " + ia.length + " vs "
                                + ib.length + "): " + imageDiff(ia, ib));
                    }
                    System.out.println("[image-oracle] member " + a.id + " == member " + b.id + " at log position " + p
                            + " (" + ia.length + " B) after " + rounds + " round(s), "
                            + (System.currentTimeMillis() - started) + " ms");
                    return;
                }
            } catch (final IllegalStateException notCycling) {
                // a member that is not running its service thread (not started yet, restarting): no read this round
                last = "round " + rounds + ": " + notCycling.getMessage();
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("member " + a.id + " and member " + b.id + " images never became equal: no"
                        + " common log position within " + timeoutMs + " ms (" + last + ")");
            }
            pumpMs(10);
        }
    }

    /**
     * One round of {@link #awaitImagesEqual}: both members' images captured at one frame, or both read at rest, or
     * null when the round found no common frame.
     */
    private ServiceThreadProbes.At[] imagesAtOneFrame(final Member a, final Member b, final long deadline) {
        final long pa = ServiceProbe.logPositionOnServiceThread(a.service, IMAGE_PROBE_MS);
        final long pb = ServiceProbe.logPositionOnServiceThread(b.service, IMAGE_PROBE_MS);
        final boolean aLeads = pa >= pb;
        final Member lead = aLeads ? a : b;
        final Member lag = aLeads ? b : a;
        try {
            final ServiceThreadProbes.Armed leadArm = ServiceProbe.armCapture(lead.service, Math.max(pa, pb) + 1,
                    IMAGE_PROBE_MS);
            final ServiceThreadProbes.Armed lagArm = ServiceProbe.armCapture(lag.service, leadArm.from(), IMAGE_PROBE_MS);
            if (lagArm.from() != leadArm.from()) {
                return null; // the member behind overtook the one ahead between the two arms
            }
            final long restAt = System.currentTimeMillis() + CAPTURE_REST_MS;
            await(() -> leadArm.result().isDone() && lagArm.result().isDone()
                            || System.currentTimeMillis() > deadline
                            || !leadArm.result().isDone() && !lagArm.result().isDone()
                            && System.currentTimeMillis() > restAt,
                    Math.max(0, deadline - System.currentTimeMillis()) + 5_000, "image capture");
            if (leadArm.result().isDone() && lagArm.result().isDone()) {
                final ServiceThreadProbes.At atLead = captured(lead, leadArm);
                final ServiceThreadProbes.At atLag = captured(lag, lagArm);
                return aLeads ? new ServiceThreadProbes.At[] {atLead, atLag}
                        : new ServiceThreadProbes.At[] {atLag, atLead};
            }
            if (leadArm.result().isDone() || lagArm.result().isDone()) {
                return null; // one member reached the frame, the other not before the deadline
            }
        } finally {
            ServiceProbe.disarmCapture(a.service);
            ServiceProbe.disarmCapture(b.service);
        }
        // no frame on either member for CAPTURE_REST_MS: the log rests, a plain read of each is at its last position
        return new ServiceThreadProbes.At[] {ServiceProbe.positionAndImage(a.service, IMAGE_PROBE_MS),
                ServiceProbe.positionAndImage(b.service, IMAGE_PROBE_MS)};
    }

    private static ServiceThreadProbes.At captured(final Member m, final ServiceThreadProbes.Armed armed) {
        try {
            return armed.result().join();
        } catch (final java.util.concurrent.CompletionException | java.util.concurrent.CancellationException e) {
            throw new IllegalStateException("member " + m.id + " capture at " + armed.from() + " failed: " + e, e);
        }
    }

    /** The v9 payload header's eight long fields, in the order {@code BalanceSnapshotCodec} writes them. */
    static final String[] IMAGE_HEADER_FIELDS = {"layoutTag", "lastAppliedTradeId", "consumePosition",
            "journalSeq", "lastLogTime", "nextOrderId", "eventSeq", "dispatchSeq"};

    /** Payload offsets of the v9 header, anchored on the codec's own {@code UNIT_OFFSET} (flags, unit, then count). */
    static final int IMAGE_UNIT_OFFSET = BalanceSnapshotCodec.UNIT_OFFSET;
    static final int IMAGE_FLAGS_OFFSET = IMAGE_UNIT_OFFSET - 1;
    static final int IMAGE_SECTION_COUNT_OFFSET = IMAGE_UNIT_OFFSET + 1;
    static final int IMAGE_SECTIONS_OFFSET = IMAGE_SECTION_COUNT_OFFSET + 4;

    /**
     * An image without what a leader change writes, so that a member that started again compares with its state of before:
     * the log time, the next order id, the gate, the leadership term and the start check. The rest is kept byte by byte.
     */
    static byte[] withoutTheTerm(final byte[] image) {
        final java.nio.ByteBuffer in = java.nio.ByteBuffer.wrap(image).order(java.nio.ByteOrder.nativeOrder());
        final java.nio.ByteBuffer out = java.nio.ByteBuffer.allocate(image.length).order(java.nio.ByteOrder.nativeOrder());
        final int base = com.openexchange.cluster.SnapshotEnvelope.payloadOffset();
        out.put(image, base, IMAGE_SECTIONS_OFFSET);
        final List<String> header = List.of(IMAGE_HEADER_FIELDS);
        out.putLong(8 * header.indexOf("lastLogTime"), 0L);
        out.putLong(8 * header.indexOf("nextOrderId"), 0L);
        final int end = base + in.getInt(8);
        for (int p = base + IMAGE_SECTIONS_OFFSET; p < end; p += 6 + in.getInt(p + 2)) {
            final short id = in.getShort(p);
            if (id != BalanceSnapshotCodec.SECTION_GATES && id != BalanceSnapshotCodec.SECTION_LEADERSHIP_TERM
                    && id != BalanceSnapshotCodec.SECTION_START_CHECK) {
                out.put(image, p, 6 + in.getInt(p + 2));
            }
        }
        return java.util.Arrays.copyOf(out.array(), out.position());
    }

    /**
     * Where two enveloped v9 images differ: the envelope's payload length, the payload header fields by name (a vs b),
     * each section whose bytes differ with its first differing offset inside the section, and the envelope's CRC32C
     * trailer. The envelope is the kit's {@code SnapshotEnvelope} (a {@code HEADER_LENGTH} header with the payload
     * length at byte 8, the payload, a {@code TRAILER_LENGTH} CRC32C). Diagnostic text for a failed equality; both
     * images are also written to an {@code image-diff-*} directory under the temp dir.
     */
    static String imageDiff(final byte[] a, final byte[] b) {
        if (IMAGE_HEADER_FIELDS.length * 8 != IMAGE_FLAGS_OFFSET) {
            throw new IllegalStateException("the v9 header names " + IMAGE_HEADER_FIELDS.length + " long fields, the codec"
                    + " puts flags at " + IMAGE_FLAGS_OFFSET);
        }
        final StringBuilder out = new StringBuilder();
        final java.nio.ByteBuffer ba = java.nio.ByteBuffer.wrap(a).order(java.nio.ByteOrder.nativeOrder());
        final java.nio.ByteBuffer bb = java.nio.ByteBuffer.wrap(b).order(java.nio.ByteOrder.nativeOrder());
        final int base = com.openexchange.cluster.SnapshotEnvelope.payloadOffset();
        try {
            final int lenA = ba.getInt(8);
            final int lenB = bb.getInt(8);
            if (lenA != lenB) {
                out.append("payloadLength ").append(lenA).append(" vs ").append(lenB).append("; ");
            }
            for (int i = 0; i < IMAGE_HEADER_FIELDS.length; i++) {
                final long va = ba.getLong(base + 8 * i);
                final long vb = bb.getLong(base + 8 * i);
                if (va != vb) {
                    out.append(IMAGE_HEADER_FIELDS[i]).append(' ').append(va).append(" vs ").append(vb).append("; ");
                }
            }
            if (a[base + IMAGE_FLAGS_OFFSET] != b[base + IMAGE_FLAGS_OFFSET]) {
                out.append("flags ").append(a[base + IMAGE_FLAGS_OFFSET]).append(" vs ")
                        .append(b[base + IMAGE_FLAGS_OFFSET]).append("; ");
            }
            if (a[base + IMAGE_UNIT_OFFSET] != b[base + IMAGE_UNIT_OFFSET]) {
                out.append("clusterTimeUnit ").append(a[base + IMAGE_UNIT_OFFSET]).append(" vs ")
                        .append(b[base + IMAGE_UNIT_OFFSET]).append("; ");
            }
            final int countA = ba.getInt(base + IMAGE_SECTION_COUNT_OFFSET);
            final int countB = bb.getInt(base + IMAGE_SECTION_COUNT_OFFSET);
            if (countA != countB) {
                out.append("sectionCount ").append(countA).append(" vs ").append(countB).append("; ");
            }
            final int endA = base + lenA;
            final int endB = base + lenB;
            int pa = base + IMAGE_SECTIONS_OFFSET;
            int pb = pa;
            for (int s = 0; s < Math.min(countA, countB) && pa + 6 <= endA && pb + 6 <= endB; s++) {
                final short ida = ba.getShort(pa);
                final int la = ba.getInt(pa + 2);
                final short idb = bb.getShort(pb);
                final int lb = bb.getInt(pb + 2);
                if (ida != idb || la != lb) {
                    out.append("section ").append(ida).append('/').append(idb).append(" length ").append(la)
                            .append(" vs ").append(lb).append("; ");
                } else {
                    for (int k = 0; k < la; k++) {
                        if (a[pa + 6 + k] != b[pb + 6 + k]) {
                            out.append("section ").append(ida).append(" (").append(la).append(" B) first differs at +")
                                    .append(k).append("; ");
                            break;
                        }
                    }
                }
                pa += 6 + la;
                pb += 6 + lb;
            }
            if (pa != endA || pb != endB) {
                out.append("sections end at ").append(pa - base).append('/').append(pb - base)
                        .append(", payload length ").append(lenA).append('/').append(lenB).append("; ");
            }
            final int crcA = ba.getInt(endA);
            final int crcB = bb.getInt(endB);
            if (crcA != crcB) {
                out.append("crc32c 0x").append(Integer.toHexString(crcA)).append(" vs 0x")
                        .append(Integer.toHexString(crcB)).append("; ");
            }
        } catch (final RuntimeException torn) {
            out.append("unparsed: ").append(torn).append("; ");
        }
        if (out.length() == 0) {
            return out.toString();
        }
        try {
            final java.nio.file.Path dir = java.nio.file.Files.createTempDirectory("image-diff-");
            java.nio.file.Files.write(dir.resolve("a.bin"), a);
            java.nio.file.Files.write(dir.resolve("b.bin"), b);
            out.append("images in ").append(dir);
        } catch (final java.io.IOException e) {
            out.append("images not written: ").append(e);
        }
        return out.toString();
    }
}
