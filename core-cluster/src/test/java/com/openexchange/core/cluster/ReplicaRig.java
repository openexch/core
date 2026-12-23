// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.CoreRestoreRig.Encoders;
import com.openexchange.core.cluster.CoreRestoreRig.Session;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.persistence.CoreLogApplier;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import com.openexchange.core.replica.ReplicaTestBindings;
import com.openexchange.cluster.NodeReadiness;
import com.openexchange.cluster.log.FrameKind;
import com.openexchange.cluster.log.LogCursor;
import com.openexchange.cluster.replica.ReplicaConfig;
import com.openexchange.cluster.replica.ReplicaContexts;
import com.openexchange.cluster.replica.ReplicaEngine;
import com.openexchange.cluster.replica.ReplicaFaults;
import com.openexchange.cluster.replica.ReplicaNegativeControl;
import com.openexchange.cluster.replica.ReplicaProcess;
import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ShadowCatalog;
import com.openexchange.cluster.shadow.ShadowCounters;
import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowHeader;
import com.openexchange.cluster.shadow.ShadowHousekeeping;
import com.openexchange.cluster.shadow.ShadowImageBuffer;
import com.openexchange.cluster.shadow.ShadowImageLoader;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.shadow.ShadowVerdicts;
import com.openexchange.cluster.testkit.LogFrame;
import com.openexchange.cluster.testkit.RecordedLog;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusterControl;
import io.aeron.cluster.codecs.ClusterAction;
import org.agrona.CloseHelper;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.AtomicCounter;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The three-member {@link ShadowClusterRig} plus an in-JVM replica built by {@link ReplicaProcess} in
 * EMBEDDED mode on its own driver, with the production core binding, a recording host (the
 * lifecycle's fatal hook is recorded, never exits the JVM), the members' snapshot images captured on their service
 * threads at each {@code onTakeSnapshot} (the image at P_cm), and the oracles the replica cluster tests share.
 */
final class ReplicaRig implements AutoCloseable {

    static final int SLOT = 3;
    static final int STRIDE = 100;
    static final long WAIT_MS = 90_000;

    /** The test fault seams ({@code throwAtFrame}, {@code mutateImage}, the slow apply). */
    static final class Faults implements ReplicaFaults {
        /** Throw on the n-th frame seen after arming (one shot); 0 = off. */
        volatile long throwAtFrame;
        volatile long framesSinceArm;
        volatile long thrownAt = -1;
        /** Flip the first payload byte before the hand-off, once. */
        volatile boolean mutateNextImage;
        volatile long mutatedAt = -1;
        /** Sleep this many ms before every frame (the slow applier of the time-lag row); 0 = off. */
        volatile long sleepPerFrameMs;
        /** The apply held until this wall time (ms): the sampler pause of the lag rows; 0 = off. */
        volatile long holdApplyUntilMs;

        /** The named-copy rig: the running replica's backup context (the seam hands it over before launch). */
        volatile io.aeron.cluster.ClusterBackup.Context backupContext;
        private long savedTimeoutNs = -1;
        private long savedIntervalNs = -1;

        @Override
        public void backupContext(final io.aeron.cluster.ClusterBackup.Context context) {
            backupContext = context;
            savedTimeoutNs = -1;
            savedIntervalNs = -1;
        }

        /**
         * {@code true} resets the backup at every SNAPSHOT_RETRIEVE (a 1 ns replication progress timeout,
         * read by the agent when it starts each snapshot retrieval, so the first poll throws "log replication has not
         * progressed" and the agent goes to RESET_BACKUP); {@code false} restores the values the backup ran with.
         */
        synchronized void wedgeSnapshotRetrieval(final boolean wedge) {
            final io.aeron.cluster.ClusterBackup.Context c = backupContext;
            if (c == null) {
                throw new IllegalStateException("no backup context (start a replica first)");
            }
            if (wedge) {
                if (savedTimeoutNs < 0) {
                    savedTimeoutNs = c.replicationProgressTimeoutNs();
                    savedIntervalNs = c.replicationProgressIntervalNs();
                }
                c.replicationProgressTimeoutNs(1).replicationProgressIntervalNs(1);
                System.out.println("[rig] backup snapshot retrieval WEDGED (replication progress timeout 1 ns)");
            } else if (savedTimeoutNs >= 0) {
                c.replicationProgressTimeoutNs(savedTimeoutNs).replicationProgressIntervalNs(savedIntervalNs);
                System.out.println("[rig] backup snapshot retrieval restored (timeout "
                        + TimeUnit.NANOSECONDS.toMillis(savedTimeoutNs) + " ms)");
                savedTimeoutNs = -1;
            }
        }

        void armThrowAtFrame(final long n) {
            framesSinceArm = 0;
            thrownAt = -1;
            throwAtFrame = n;
        }

        @Override
        public void beforeFrame(final FrameKind kind, final long logPosition) {
            while (System.currentTimeMillis() < holdApplyUntilMs) {
                try {
                    Thread.sleep(5);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            final long sleep = sleepPerFrameMs;
            if (sleep > 0) {
                try {
                    Thread.sleep(sleep);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            final long n = throwAtFrame;
            if (n > 0 && ++framesSinceArm >= n) {
                throwAtFrame = 0;
                thrownAt = logPosition;
                throw new IllegalStateException("Faults.throwAtFrame: injected apply failure at " + logPosition);
            }
        }

        @Override
        public void beforeOffer(final ShadowImageBuffer image, final LogCursor at) {
            if (mutateNextImage) {
                mutateNextImage = false;
                mutatedAt = at.logPosition();
                final org.agrona.MutableDirectBuffer payload = image.payloadView();
                // the snapshot envelope's first bytes: the scratch restore refuses the image (decode, not a quiet value)
                for (int i = 0; i < 8; i++) {
                    payload.putByte(i, (byte)~payload.getByte(i));
                }
            }
        }
    }

    /** A member's image key: the member and the SNAPSHOT action position it serialized at. */
    record MemberPosition(int memberId, long logPosition) {
    }

    final ShadowClusterRig rig;
    /** Every member image by (member, action position), captured on the service thread in {@code onTakeSnapshot}. */
    final Map<MemberPosition, byte[]> imageAt = new ConcurrentHashMap<>();
    /** Test seam (a control): keep only the newest image per member, the shape before the per-position map. */
    volatile boolean keepOnlyLastImagePerMember;
    /** Every {@code host.hold} reason (the oracle mismatch hold; the process stays up). */
    final List<String> holds = new CopyOnWriteArrayList<>();
    final Map<Integer, Long> snapshotsTaken = new ConcurrentHashMap<>();
    final List<String> fatals = new CopyOnWriteArrayList<>();
    /** Every {@code host.restart(code, reason)} as {@code <code> <reason>} (a decided re-bootstrap exits 3). */
    final List<String> restarts = new CopyOnWriteArrayList<>();
    final List<String> aeronErrors = new CopyOnWriteArrayList<>();
    final Faults faults = new Faults();
    ReplicaProcess replica;
    ReplicaEngine binding;
    private AeronArchive testArchive;

    Client admin;
    Client tool;
    Client gw;
    Client bridge;
    Member clientHost;
    private final Encoders enc = new Encoders();
    private long nextOrder = 1;
    private long expiresAt;

    ReplicaRig(final int portBase, final String name) {
        this(new ShadowClusterRig(portBase, name));
    }

    ReplicaRig(final ShadowClusterRig rig) {
        System.setProperty(ReplicaFaults.PROPERTY, "true");
        this.rig = rig;
    }

    // ---------------------------------------------------------------------------------------------- members

    void bootAll() {
        rig.bootAll();
        for (final Member m : rig.members) {
            hook(m);
        }
    }

    /** The member's image at each {@code onTakeSnapshot}, captured on its service thread (state at P_cm). */
    void hook(final Member m) {
        ServiceProbe.afterTakeSnapshot(m.service, () -> {
            final byte[] image = ServiceProbe.image(m.service);
            final long position = ServiceProbe.logPosition(m.service);
            if (keepOnlyLastImagePerMember) {
                imageAt.keySet().removeIf(k -> k.memberId() == m.id);
            }
            imageAt.put(new MemberPosition(m.id, position), image);
            snapshotsTaken.merge(m.id, 1L, Long::sum);
        });
    }

    /** Member {@code memberId}'s image at {@code p}, or {@code no member image captured at <P> for member <id>}. */
    byte[] memberImage(final int memberId, final long p) {
        final byte[] image = imageAt.get(new MemberPosition(memberId, p));
        if (image == null) {
            throw new AssertionError("no member image captured at " + p + " for member " + memberId);
        }
        return image;
    }

    /**
     * ADOPT, then GATEWAY, BRIDGE, TOOL and ADMIN sessions through {@code host} (a member that is not killed by the
     * test), the order-entry gate open and funded users.
     */
    void story(final Member host, final int users) throws InterruptedException {
        clientHost = host;
        admin = rig.connect(SessionClass.ADMIN, host);
        rig.adopt(admin);
        tool = rig.connect(SessionClass.TOOL, host);
        gw = rig.connect(SessionClass.GATEWAY, host);
        bridge = rig.connect(SessionClass.BRIDGE, host);
        final List<Session> all = rig.sessions();
        CoreRestoreRig.register(gw.session, SessionClass.GATEWAY, false, false, all);
        CoreRestoreRig.register(bridge.session, SessionClass.BRIDGE, true, false, all);
        CoreRestoreRig.bindMe(bridge.session, rig.adoptGenesis, all);
        CoreRestoreRig.offer(admin.session, enc.buf, enc.gateOpen(0xAD1L), all);
        rig.await(() -> admin.in.count(f -> f.startsWith("ADMINACK ref=73 result=ACCEPTED")) > 0, 60_000,
                "the ADMIN gate open must be ACCEPTED");
        for (long u = 1; u <= users; u++) {
            CoreRestoreRig.offer(tool.session, enc.buf, enc.deposit(0, u, CoreRestoreRig.usd(),
                    1_000_000 * ShadowClusterRig.ONE), all);
            CoreRestoreRig.offer(tool.session, enc.buf, enc.deposit(0, u,
                    CoreRestoreRig.baseAssetOf(CoreRestoreRig.marketOf(u)), 1_000 * ShadowClusterRig.ONE), all);
        }
        CoreRestoreRig.offer(tool.session, enc.buf, enc.deposit(99, 1, CoreRestoreRig.usd(), ShadowClusterRig.ONE), all);
        rig.await(() -> tool.in.lastDepositAckCorr == 99, 120_000, "the funding deposits must be applied");
        tool.corr = 100;
        expiresAt = (System.currentTimeMillis() + TimeUnit.DAYS.toMillis(1)) * 1_000L; // epoch us
        orders(users, 2 * users);
    }

    /** {@code n} GATEWAY GTD limit orders over users {@code 1..users} expiring in a day, every one accepted. */
    void orders(final int users, final int n) {
        orders(users, n, expiresAt);
    }

    /**
     * {@code n} GATEWAY GTD limit orders over users {@code 1..users} expiring at {@code expiresAtUs} (epoch
     * microseconds of cluster time; a near expiry makes the deadline sweep fire: TimerEvent frames in the log), every
     * one accepted: a reject fails the rig (an expiry in the past or in the wrong unit is refused EXPIRED at admission,
     * and a batch answered only by rejects proves nothing about the sweep). Returns the batch's order ids
     * {@code {first, last}}: ids are allocated in log order and this session is the only creator while it waits.
     */
    long[] orders(final int users, final int n, final long expiresAtUs) {
        final int acks0 = gw.in.acks;
        final int rejects0 = gw.in.rejects;
        send(users, n, expiresAtUs);
        if (gw.in.rejects != rejects0 || gw.in.acks - acks0 != n) {
            throw new AssertionError("every GTD create must be accepted: " + (gw.in.acks - acks0) + " acks and "
                    + (gw.in.rejects - rejects0) + " rejects for " + n + " creates expiring at " + expiresAtUs
                    + " us (first reject on the session: " + gw.in.firstReject + ")");
        }
        final long last = gw.in.lastAckOrderId;
        return new long[] {last - n + 1, last};
    }

    /** {@code n} GATEWAY GTD limit orders, each answered (an ack or a reject). */
    private void send(final int users, final int n, final long expiresAtUs) {
        final List<Session> all = rig.sessions();
        final int target = gw.in.acks + gw.in.rejects + n;
        for (int i = 0; i < n; i++) {
            final long user = 1 + (nextOrder % users);
            final boolean buy = nextOrder % 2 == 0;
            final int market = CoreRestoreRig.marketOf(user);
            CoreRestoreRig.offer(gw.session, enc.buf, enc.limit(nextOrder, user, nextOrder, market, buy,
                    CoreRestoreRig.priceOf(market, buy, (int)(nextOrder % 7)), ShadowClusterRig.ONE / 10,
                    TimeInForce.GTD, expiresAtUs), all);
            nextOrder++;
        }
        rig.await(() -> gw.in.acks + gw.in.rejects >= target, 120_000, "every GTD create must be answered");
    }

    /**
     * Every order of {@code batch} ({@link #orders(int, int, long)}'s ids) carries {@code expiresAtUs} and has been
     * expired by the deadline sweep ({@code F_EXPIRY_REQUESTED}) on every live member, within {@code timeoutMs}.
     */
    void awaitExpired(final long[] batch, final long expiresAtUs, final long timeoutMs) {
        final String[] last = {"not read"};
        rig.await(() -> rig.live().stream().allMatch(m -> {
            try {
                for (long id = batch[0]; id <= batch[1]; id++) {
                    final com.openexchange.core.application.engine.order.CoreOrder o =
                            m.service.engine().orders().orders().get(id);
                    if (o == null || o.expiresAtUs != expiresAtUs) {
                        throw new AssertionError("order " + id + " on member " + m.id + " is not this batch's ("
                                + (o == null ? "absent" : "expires at " + o.expiresAtUs) + ", batch " + expiresAtUs
                                + ")");
                    }
                    if (!o.has(com.openexchange.core.application.engine.order.CoreOrder.F_EXPIRY_REQUESTED)) {
                        last[0] = "order " + id + " on member " + m.id + " not expired yet";
                        return false;
                    }
                }
                return true;
            } catch (final AssertionError wrong) {
                throw wrong;
            } catch (final RuntimeException stillApplying) {
                return false; // read from the test thread while the service thread changes the map: read again
            }
        }), timeoutMs, () -> "the sweep must expire orders " + batch[0] + ".." + batch[1] + " on every live member: "
                + last[0]);
        System.out.println("[rig] the sweep expired orders " + batch[0] + ".." + batch[1] + " on every live member");
    }

    /**
     * After a leader kill: a fresh TOOL session through the same host (the shadow leader-change tests reconnect too; an
     * old session may not fail over within the offer timeout).
     */
    void reconnectTool() throws InterruptedException {
        rig.forget(tool);
        tool = rig.connect(SessionClass.TOOL, clientHost);
    }

    /**
     * A RegisterSession from {@code c} asserting {@code asserted}: returns the AdminAck line
     * ({@code ADMINACK ref=80 result=<r> reason=<reason>}) the registry decided on apply (so it is in the log).
     */
    String register(final Client c, final SessionClass asserted, final boolean resumable) {
        final long before = c.in.count(f -> f.startsWith("ADMINACK ref=80"));
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        final int len = TestAuth.encodeRegisterSession(buf, 0x8E7L, asserted, resumable, true, false, false, false, false,
                false, false);
        c.offer(buf, len);
        rig.await(() -> c.in.count(f -> f.startsWith("ADMINACK ref=80")) > before, 30_000,
                () -> "no AdminAck for a " + asserted + " RegisterSession: " + c.in.frames);
        final List<String> acks = c.in.frames.stream().filter(f -> f.startsWith("ADMINACK ref=80")).toList();
        return acks.get(acks.size() - 1);
    }

    /**
     * The two registrations the registry refuses: a GATEWAY session asserting BRIDGE ({@code UNAUTHORIZED_CLASS})
     * and a BRIDGE session registering non-resumable ({@code NOT_RESUMABLE}); the core closes both after the answer.
     */
    void rejectedRegistrations() throws InterruptedException {
        final Client wrongClass = rig.connect(SessionClass.GATEWAY, clientHost);
        final String a = register(wrongClass, SessionClass.BRIDGE, true);
        if (!a.contains("result=REJECTED reason=UNAUTHORIZED_CLASS")) {
            throw new AssertionError("a GATEWAY session asserting BRIDGE was not refused UNAUTHORIZED_CLASS: " + a);
        }
        final Client notResumable = rig.connect(SessionClass.BRIDGE, clientHost);
        final String b = register(notResumable, SessionClass.BRIDGE, false);
        if (!b.contains("result=REJECTED reason=NOT_RESUMABLE")) {
            throw new AssertionError("a non-resumable BRIDGE registration was not refused NOT_RESUMABLE: " + b);
        }
        System.out.println("[rig] rejected registrations: " + a + "; " + b);
    }

    /** A CoreConfig of config {@code version} (behaviour 5, the only one) through the ADMIN session, ACCEPTED. */
    void configSwitch(final long version) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
        final long before = admin.in.count(f -> f.startsWith("ADMINACK ref=70 result=ACCEPTED"));
        admin.offer(buf, Encoders.coreConfig(buf, 0x7C0L + version, version, rig.adoptGenesis));
        rig.await(() -> admin.in.count(f -> f.startsWith("ADMINACK ref=70 result=ACCEPTED")) > before, 30_000,
                () -> "the CoreConfig switch to version " + version + " must be ACCEPTED: " + admin.in.frames);
    }

    /**
     * Every client moved to sessions through {@code host} (the old ones closed): a member a test is about to kill
     * must not carry the clients' media driver. GATEWAY and BRIDGE register again.
     */
    void moveClientsTo(final Member host) throws InterruptedException {
        for (final Client c : List.of(admin, tool, gw, bridge)) {
            rig.forget(c);
        }
        clientHost = host;
        // A BRIDGE identity is exclusive (a second live registration is refused DUPLICATE_IDENTITY and closed): the
        // old BRIDGE session's close must be applied on every live member before the new one registers
        rig.await(() -> rig.live().stream().allMatch(m -> {
            try {
                return m.service.engine().sessions().registeredCount(SessionClass.BRIDGE) == 0;
            } catch (final RuntimeException stillClosing) {
                return false; // read from the test thread while the service thread changes the map: read again
            }
        }), 30_000, "the old BRIDGE session's close must be applied on every live member");
        admin = rig.connect(SessionClass.ADMIN, host);
        tool = rig.connect(SessionClass.TOOL, host);
        gw = rig.connect(SessionClass.GATEWAY, host);
        bridge = rig.connect(SessionClass.BRIDGE, host);
        final List<Session> all = rig.sessions();
        CoreRestoreRig.register(gw.session, SessionClass.GATEWAY, false, false, all);
        CoreRestoreRig.register(bridge.session, SessionClass.BRIDGE, true, false, all);
    }

    /**
     * Light traffic: deposits plus orders. Filler: the loops that grow a history with it outrun the per-user rate
     * limit (1000 orders a minute), so its creates must be answered but may be refused; the batches a test relies on
     * go through {@link #orders(int, int, long)}, which refuses any reject.
     */
    void traffic(final int deposits, final int orders) {
        tool.deposits(deposits);
        if (orders > 0) {
            send(4, orders, expiresAt);
        }
    }

    /**
     * Grows a new history so that one of its frames ends exactly where the running replica's copy of the old log
     * stopped. The backup resumes that recording at its stop, and the members' archive replays only from a frame
     * boundary: at any other stop the replica never receives the new history. Call it while the new history is still
     * below the stop.
     */
    void frameEndAtTheReplicasLogStop(final String what) {
        rig.await(() -> probe().detail().contains(" liveRecording=none "), 30_000,
                () -> what + ": the replica's log recording never stopped: " + probe().detail());
        final long stop = replica.follower().recordedPosition();
        long at = quietCommit();
        while (stop - at > ALIGN_WITHIN) {
            tool.deposits((int)((stop - at - ALIGN_WITHIN) / DEPOSIT_FRAME) + 1);
            at = quietCommit();
        }
        // right after a frame, so the burst below ends before the next liveness tick (every 500 ms)
        final long gap = stop - at;
        int requests = 0;
        while (requests < 4 && (gap - requests * REQUEST_FRAME) % DEPOSIT_FRAME != 0) {
            requests++;
        }
        final long deposits = (gap - requests * REQUEST_FRAME) / DEPOSIT_FRAME;
        if (requests == 4 || deposits < 1) {
            throw new AssertionError(what + " precondition: no frames fill " + at + " to the log stop " + stop);
        }
        for (int i = 0; i < requests; i++) {
            CoreRestoreRig.offer(gw.session, enc.buf, enc.orderEvents(0xA11L + i, 0, 1), rig.sessions());
        }
        tool.deposits((int)deposits);
        rig.await(() -> commit() >= stop, 30_000, () -> what + ": the new history never reached " + stop);
        System.out.println("[rig] " + what + ": the new history filled " + at + " to the replica's log stop " + stop
                + " (" + requests + " requests, " + deposits + " deposits); a frame ends there: "
                + Arrays.stream(rig.captureCommitted(rig.live().get(0)).positions()).anyMatch(p -> p == stop));
    }

    /** The log frames of one deposit and of one order events request, and the distance filled exactly with them. */
    private static final int DEPOSIT_FRAME = 128;
    private static final int REQUEST_FRAME = 96;
    private static final int ALIGN_WITHIN = 1_024;

    // ---------------------------------------------------------------------------------------------- replica

    /** A replica child's probe port: what {@code ReplicaSettings} computes for slot 3 at stride 100 on {@code portBase}. */
    static int nodePort(final int portBase) {
        return com.openexchange.cluster.ClusterPorts.port(SLOT, portBase,
                com.openexchange.cluster.ClusterPorts.NODE_ENDPOINT_OFFSET, STRIDE);
    }

    static int freeTcp() {
        return com.openexchange.core.TestPorts.port();
    }

    File replicaBase(final String name) {
        return new File(rig.tmp, name);
    }

    /** The test defaults: slot {@code slot}, its own dirs under the rig, the REPLICA credential, small buffers. */
    ReplicaConfig.Builder builder(final int slot, final String name) {
        return ReplicaConfig.builder()
                .memberHosts(rig.hosts)
                .portBase(rig.portBase)
                .portStride(STRIDE)
                // no default in the kit: the embedded driver and its client timeouts at the test values
                .driverMode(ReplicaConfig.DriverMode.EMBEDDED)
                .driverClientLivenessMs(Long.parseLong(
                        com.openexchange.core.KitTestSettings.REPLICA.get("TRANSPORT_DRIVER_CLIENT_LIVENESS_MS")))
                .driverPublicationUnblockMs(Long.parseLong(
                        com.openexchange.core.KitTestSettings.REPLICA.get("TRANSPORT_DRIVER_PUBLICATION_UNBLOCK_MS")))
                .slot(slot)
                .replicaAddress("localhost")
                .baseDir(replicaBase(name))
                .aeronDir(new File(rig.tmp, name + "-driver").getAbsolutePath())
                .engineId(CoreLogApplier.ENGINE_ID_CORE)
                .nodePort(freeTcp())
                .credentials(TestAuth.credentialsOf(SessionClass.REPLICA).backupSupplier())
                .archiveCredentials(TestAuth.credentialsOf(SessionClass.REPLICA).archiveSupplier())
                .archiveKeys(com.openexchange.cluster.auth.AuthKeyTable.fromSpec(TestAuth.KEYS,
                        com.openexchange.core.auth.CoreAuth.POLICY))
                .backupQueryIntervalMs(12_000)
                .shadowBufferMb(16)
                .shadowTermLength("1m")
                .scanPeriodMs(500)
                .deepReadPaceMs(0)
                .socketBufferLength(1024 * 1024)
                .archiveSegmentLength(Math.max(rig.segmentLength, 4 * 1024 * 1024))
                // the profile's archive durability settings (the surefire environment carries every profile's values)
                .archiveDurability(com.openexchange.cluster.ArchiveDurability.fromEnv())
                .clusterTime(com.openexchange.core.TestClusterTime.US)
                .testHooks(faults, EnumSet.noneOf(ReplicaNegativeControl.class));
    }

    ReplicaProcess startReplica(final ReplicaConfig cfg) {
        return startReplica(cfg, ReplicaTestBindings.production(() -> fatals.add("CoreConfig cross-check failed")));
    }

    ReplicaProcess startReplica(final ReplicaConfig cfg, final ReplicaEngine engine) {
        if (replica != null) {
            throw new IllegalStateException("a replica is running (one replica per core cluster)");
        }
        fatals.clear();
        holds.clear();
        restarts.clear();
        binding = engine;
        replica = ReplicaProcess.launch(cfg, engine, new ReplicaProcess.Host() {
            @Override
            public void fatal(final String reason) {
                fatals.add(reason);
                System.err.println("[REPLICA-TEST] host.fatal: " + reason);
            }

            @Override
            public void onError(final Throwable t, final boolean externalDriver) {
                aeronErrors.add(String.valueOf(t));
            }

            @Override
            public void awaitExternalDriver(final String aeronDir, final long timeoutMs) {
                throw new IllegalStateException("the in-JVM rig runs EMBEDDED");
            }

            @Override
            public void restart(final int code, final String reason) {
                restarts.add(code + " " + reason);
                System.err.println("[REPLICA-TEST] host.restart(" + code + "): " + reason);
            }

            @Override
            public void hold(final String reason) {
                holds.add(reason);
                System.err.println("[REPLICA-TEST] host.hold: " + reason);
            }
        }, null);
        return replica;
    }

    /** The in-JVM stop: endpoint, follower, writer, housekeeping, clients, backup, archive, driver. */
    void stopReplica() {
        CloseHelper.quietClose(testArchive);
        testArchive = null;
        CloseHelper.quietClose(replica);
        replica = null;
    }

    /** A pause past the members' session timeout (10 s): what an earlier replica left open there has ended. */
    void windowGap() {
        rig.pumpMs(12_500);
    }

    void awaitBootstrapped(final long timeoutMs) {
        rig.await(() -> replica.follower().bootstrapDone() || !fatals.isEmpty(), timeoutMs,
                () -> "the replica never bootstrapped: " + replica.readiness().probe().detail());
        if (!replica.follower().bootstrapDone()) {
            throw new AssertionError("the replica refused its bootstrap: " + fatals);
        }
    }

    /** Applied up to every live member's commit position (the replica caught up). */
    void awaitCaughtUp(final long timeoutMs) {
        rig.await(() -> {
            final long commit = commit();
            return replica.follower().appliedPosition() >= commit && commit > 0;
        }, timeoutMs, () -> "the replica never caught up: applied=" + replica.follower().appliedPosition()
                + " commit=" + commit() + " " + replica.readiness().probe().detail());
    }

    /**
     * How long the log must stand still to count as idle. With no traffic the leader appends only its liveness tick,
     * one 64 B timer frame every 500 ms.
     */
    static final long IDLE_MS = 50;

    /**
     * The commit position right after a frame was committed: every live member's commit counter reads one value that
     * differs from the first value they all read here (or the log stood still for {@link #IDLE_MS}). The members'
     * logs then end at that position, and with no traffic the next frame is a liveness tick (every 500 ms), so the
     * caller acts right after this returns (a leader stopped then leaves every follower with the same log).
     */
    long quietCommit() {
        final long[] seen = {Long.MIN_VALUE, -1, 0}; // {the first agreed value, the result, when it was first read}
        rig.await(() -> {
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            for (final Member m : rig.live()) {
                final long c = m.cfg.consensusModuleContext().commitPositionCounter().get();
                min = Math.min(min, c);
                max = Math.max(max, c);
            }
            if (min != max) {
                return false;
            }
            final long now = System.currentTimeMillis();
            if (seen[0] == Long.MIN_VALUE) {
                seen[0] = min;
                seen[2] = now;
                return false;
            }
            if (min != seen[0] || now - seen[2] >= IDLE_MS) {
                seen[1] = min;
                return true;
            }
            return false;
        }, 30_000, () -> "the members' commit positions never agreed after a commit: " + commitPositions()
                + "; the last frames " + lastFrames());
        return seen[1];
    }

    /** The last committed frames of a live member: kind, end position, and the timer id or session of each. */
    String lastFrames() {
        final List<LogFrame> frames = rig.captureCommitted(rig.live().get(0)).frames();
        final StringBuilder sb = new StringBuilder();
        for (final LogFrame f : frames.subList(Math.max(0, frames.size() - 12), frames.size())) {
            sb.append(sb.length() == 0 ? "" : ", ").append(f.kind()).append('@').append(f.position())
                    .append(f.kind() == FrameKind.TIMER_EVENT ? " timer " + f.correlationId()
                            : f.kind() == FrameKind.SESSION_MESSAGE ? " session " + f.clusterSessionId() : "")
                    .append(" t=").append(f.timestamp());
        }
        return sb.toString();
    }

    String commitPositions() {
        final StringBuilder sb = new StringBuilder();
        for (final Member m : rig.live()) {
            sb.append(sb.length() == 0 ? "" : ", ").append(m.id).append('=')
                    .append(m.cfg.consensusModuleContext().commitPositionCounter().get());
        }
        return sb.toString();
    }

    /**
     * Deposits in batches until every live member's commit position is past {@code position}; returns that commit
     * position. A row that needs a log of some length makes it with traffic: an idle leader appends only its liveness
     * tick (64 B every 500 ms), so waiting does not grow the log.
     */
    long depositUntilCommitPast(final long position) {
        final long deadline = System.currentTimeMillis() + 120_000;
        long commit;
        while ((commit = commit()) <= position) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("the commit position never passed " + position + " with deposits: "
                        + commitPositions());
            }
            tool.deposits(100);
        }
        return commit;
    }

    long commit() {
        long min = Long.MAX_VALUE;
        for (final Member m : rig.live()) {
            min = Math.min(min, m.cfg.consensusModuleContext().commitPositionCounter().get());
        }
        return min == Long.MAX_VALUE ? -1 : min;
    }

    NodeReadiness.Probe probe() {
        return replica.readiness().probe();
    }

    /** {@code GET /ready} over the replica's node endpoint: {status, body}. */
    String[] httpReady() {
        try {
            final HttpURLConnection c = (HttpURLConnection)URI.create("http://localhost:" + replica.endpoint().port()
                    + "/ready").toURL().openConnection();
            c.setConnectTimeout(2_000);
            c.setReadTimeout(2_000);
            final int code = c.getResponseCode();
            final java.io.InputStream in = code >= 400 ? c.getErrorStream() : c.getInputStream();
            final String body = in == null ? "" : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            c.disconnect();
            return new String[] {Integer.toString(code), body};
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One metric value from the replica's {@code /metrics} body (exact name, labels included), -1 when absent. */
    long metric(final String name) {
        for (final String line : replica.metrics().body().split("\n")) {
            if (line.startsWith(name + " ")) {
                return Long.parseLong(line.substring(name.length() + 1).trim());
            }
        }
        return -1;
    }

    // ---------------------------------------------------------------------------------------------- shadows

    ShadowCatalog.Scan scan() {
        final ShadowHousekeeping hk = replica.housekeeping().housekeeping();
        return hk == null ? null : hk.scan();
    }

    static ShadowKind kindOf(final LogicalShadow s) {
        return s.representative().header().kindEnum();
    }

    /** VERIFIED positions of {@code kind} (null: any) in the newest housekeeping scan. */
    List<Long> verified(final ShadowKind kind) {
        final List<Long> out = new ArrayList<>();
        final ShadowCatalog.Scan s = scan();
        if (s != null) {
            for (final LogicalShadow v : s.verified()) {
                if (kind == null || kindOf(v) == kind) {
                    out.add(v.logPosition());
                }
            }
        }
        out.sort(Long::compare);
        return out;
    }

    /** Every recording's (position, state) in the newest scan, for failure texts. */
    String describeScan() {
        final ShadowCatalog.Scan s = scan();
        if (s == null) {
            return "no scan";
        }
        final StringBuilder sb = new StringBuilder();
        for (final ShadowEntry e : s.all()) {
            sb.append(" rec=").append(e.recordingId()).append(':').append(e.header() == null ? -1
                    : e.header().logPosition()).append(':').append(e.state());
            if (e.header() != null) {
                sb.append(':').append(e.header().kindEnum()).append(':').append(e.producer());
            }
        }
        return sb.toString();
    }

    LogicalShadow awaitVerified(final long position, final ShadowKind kind, final long timeoutMs) {
        rig.await(() -> verified(kind).contains(position) || !fatals.isEmpty(), timeoutMs,
                () -> "no VERIFIED " + kind + " shadow at " + position + " within " + timeoutMs + " ms: "
                        + describeScan() + " " + probe().detail());
        if (!verified(kind).contains(position)) {
            throw new AssertionError("the replica halted before a VERIFIED " + kind + " shadow at " + position + ": "
                    + fatals);
        }
        return scan().atPosition(position);
    }

    /** A scan of the replica's archive by a catalog of the test's own (no verdict cache, not the housekeeping one). */
    ShadowCatalog.Scan freshScan() {
        return scanOf(replica.aeron(), replicaArchive(), replica.config().clusterId(),
                Math.max(replica.follower().knownGenesis(), 0));
    }

    /** A scan of a replica archive through any client of it (the external-driver test reads a child replica's over it). */
    static ShadowCatalog.Scan scanOf(final io.aeron.Aeron aeron, final AeronArchive archive, final int clusterId,
                                     final long genesis) {
        return new ShadowCatalog(aeron, archive, CoreLogApplier.ENGINE_ID_CORE, clusterId, genesis,
                new ShadowVerdicts(), ShadowCatalog.DEFAULT_LIST_BATCH, SystemNanoClock.INSTANCE,
                TimeUnit.SECONDS.toNanos(30), new ShadowCounters()).scan();
    }

    /** Header positions of every shadow recording (any state) in a fresh scan. */
    List<Long> allShadowPositions() {
        final List<Long> out = new ArrayList<>();
        for (final ShadowEntry e : freshScan().all()) {
            if (e.header() != null) {
                out.add(e.header().logPosition());
            }
        }
        out.sort(Long::compare);
        return out;
    }

    /** The shadow test producer writing into the replica's archive (forgeries, crashed writes). */
    com.openexchange.core.infrastructure.persistence.TestShadowProducer producerOnReplica() {
        return new com.openexchange.core.infrastructure.persistence.TestShadowProducer(replica.aeron(),
                replicaArchive(), replica.config().clusterId(), replica.config().archiveDir());
    }

    /** A client of the replica's archive on the replica's own Aeron client (closed by {@link #stopReplica}). */
    AeronArchive replicaArchive() {
        if (testArchive == null) {
            testArchive = AeronArchive.connect(ReplicaContexts.localArchiveClient(replica.config())
                    .aeron(replica.aeron()).ownsAeronClient(false));
        }
        return testArchive;
    }

    /** Whether {@code recordingId} is still listed by the replica's archive. */
    boolean inReplicaArchive(final long recordingId) {
        return replicaArchive().listRecording(recordingId, (a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, q) -> { }) > 0;
    }

    /**
     * Every recording id the backup RecordingLog of the replica named {@code name} references (any entry type), read
     * from its {@code cluster/} dir; empty when there is none.
     */
    java.util.Set<Long> recordingLogIds(final String name) {
        final java.util.Set<Long> ids = new java.util.TreeSet<>();
        final File clusterDir = new File(replicaBase(name), "cluster");
        if (!new File(clusterDir, io.aeron.cluster.RecordingLog.RECORDING_LOG_FILE_NAME).exists()) {
            return ids;
        }
        try (io.aeron.cluster.RecordingLog log = new io.aeron.cluster.RecordingLog(clusterDir, false)) {
            for (final io.aeron.cluster.RecordingLog.Entry e : log.entries()) {
                ids.add(e.recordingId);
            }
        }
        return ids;
    }

    /** The payload bytes of {@code shadow}'s representative copy, loaded and digest-checked by the kit loader. */
    byte[] payload(final LogicalShadow shadow) {
        return payloadOf(replica.aeron(), replicaArchive(), shadow);
    }

    /** {@link #payload} through any client of the replica archive. */
    static byte[] payloadOf(final io.aeron.Aeron aeron, final AeronArchive archive, final LogicalShadow shadow) {
        final ShadowEntry e = shadow.representative();
        final UnsafeBuffer into = new UnsafeBuffer(ByteBuffer.allocateDirect((int)e.header().payloadLength()));
        final ShadowImageLoader loader = new ShadowImageLoader(aeron, archive, new ShadowVerdicts(),
                SystemNanoClock.INSTANCE, TimeUnit.SECONDS.toNanos(30), new ShadowCounters());
        final ShadowImageLoader.LoadResult r = loader.load(e, into);
        if (!r.ok()) {
            throw new AssertionError("the shadow at " + shadow.logPosition() + " does not load: " + r.kind() + " "
                    + r.reason());
        }
        final byte[] out = new byte[r.loaded().length()];
        r.loaded().payload().getBytes(0, out);
        return out;
    }

    /** The follow oracle: the replica's image at {@code p} equals the members' {@code encodeSnapshot} at p. */
    static void assertPayloadEqualsMember(final long p, final byte[] replica, final byte[] member) {
        if (!Arrays.equals(replica, member)) {
            int at = 0;
            while (at < Math.min(replica.length, member.length) && replica[at] == member[at]) {
                at++;
            }
            throw new AssertionError("payload differs from member snapshot at " + p + " (replica " + replica.length
                    + " B, member " + member.length + " B, first difference at byte " + at + ")");
        }
    }

    /** Flips one payload byte of a shadow recording in its segment file (TestShadowProducer.flipPayloadByte). */
    static void flipPayloadByte(final File archiveDir, final long recordingId) {
        final File segment = new File(archiveDir, recordingId + "-0.rec");
        if (!segment.isFile()) {
            throw new IllegalStateException("segment file " + segment + " not found");
        }
        final long offset = ShadowHeader.FRAME_LENGTH + 32
                + com.openexchange.cluster.shadow.ShadowImageBlock.LENGTH + 64;
        try (RandomAccessFile f = new RandomAccessFile(segment, "rw")) {
            f.seek(offset);
            final int b = f.read();
            f.seek(offset);
            f.write(b ^ 0x01);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ---------------------------------------------------------------------------------------------- cluster

    /** A control toggle on the leader (SNAPSHOT or STANDBY_SNAPSHOT), retried while another action holds it. */
    void toggle(final ClusterControl.ToggleState state) {
        final Member leader = rig.awaitLeader(null);
        final AtomicCounter toggle = ClusterControl.findControlToggle(
                leader.cfg.consensusModuleContext().aeron().countersReader(),
                leader.cfg.consensusModuleContext().clusterId());
        rig.await(() -> state.toggle(toggle), 30_000, "the " + state + " toggle was not accepted");
    }

    /** The CLUSTER_ACTION SNAPSHOT frames with {@code flags} in {@code m}'s committed log, as frame ends. */
    List<Long> actionFrames(final Member m, final int flags) {
        final RecordedLog log = rig.captureCommitted(m);
        final List<Long> out = new ArrayList<>();
        for (final LogFrame f : log.frames()) {
            if (f.kind() == FrameKind.CLUSTER_ACTION && f.action() == ClusterAction.SNAPSHOT && f.flags() == flags) {
                out.add(f.position());
            }
        }
        return out;
    }

    static void each(final Iterable<Member> members, final Consumer<Member> body) {
        for (final Member m : members) {
            body.accept(m);
        }
    }

    static Set<ReplicaNegativeControl> off(final ReplicaNegativeControl... controls) {
        final EnumSet<ReplicaNegativeControl> s = EnumSet.noneOf(ReplicaNegativeControl.class);
        s.addAll(Arrays.asList(controls));
        return s;
    }

    /**
     * The named-copy rig: what a backup reset during SNAPSHOT_RETRIEVE leaves in the replica archive, made exactly: a
     * stopped recording on the member snapshot's stream holding a message-exact PREFIX of member {@code m}'s service
     * snapshot at {@code position}. {@code throughEnd} false: the BEGIN marker only (no END); true: every message
     * through Aeron's END marker plus the first {@code payloadBytes} of the service payload (its envelope then fails
     * length and CRC). Returns the new recording id.
     */
    long partialCopy(final Member m, final long position, final boolean throughEnd, final int payloadBytes) {
        long src = -1;
        try (io.aeron.cluster.RecordingLog log = new io.aeron.cluster.RecordingLog(
                m.cfg.consensusModuleContext().clusterDir(), false)) {
            for (final io.aeron.cluster.RecordingLog.Entry e : log.entries()) {
                if (e.type == io.aeron.cluster.RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == 0
                        && e.logPosition == position) {
                    src = e.recordingId;
                }
            }
        }
        if (src < 0) {
            throw new AssertionError("partial-copy rig: member " + m.id + " has no service snapshot at " + position);
        }
        final long[] d = {-1, -1, -1};
        rig.archive(m).listRecording(src, (a, b, c, ts0, ts1, start, stop, h, i, j, k, l, streamId, n, o, q) -> {
            d[0] = start;
            d[1] = stop;
            d[2] = streamId;
        });
        final List<byte[]> messages = new ArrayList<>();
        new com.openexchange.cluster.shadow.ShadowReplay(rig.aeron(m), rig.archive(m), SystemNanoClock.INSTANCE)
                .readAll(src, d[0], d[1], (buffer, offset, length, header) -> {
                    final byte[] b = new byte[length];
                    buffer.getBytes(offset, b);
                    messages.add(b);
                }, System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
        final io.aeron.cluster.codecs.MessageHeaderDecoder hd = new io.aeron.cluster.codecs.MessageHeaderDecoder();
        final io.aeron.cluster.codecs.SnapshotMarkerDecoder md = new io.aeron.cluster.codecs.SnapshotMarkerDecoder();
        final List<byte[]> prefix = new ArrayList<>();
        boolean ended = false;
        for (final byte[] msg : messages) {
            if (ended) {
                if (payloadBytes > 0) {
                    prefix.add(Arrays.copyOf(msg, Math.min(payloadBytes, msg.length)));
                }
                break;
            }
            prefix.add(msg);
            final UnsafeBuffer ub = new UnsafeBuffer(msg);
            if (msg.length >= io.aeron.cluster.codecs.MessageHeaderDecoder.ENCODED_LENGTH) {
                hd.wrap(ub, 0);
                if (hd.schemaId() == io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_ID
                        && hd.templateId() == io.aeron.cluster.codecs.SnapshotMarkerDecoder.TEMPLATE_ID) {
                    md.wrap(ub, io.aeron.cluster.codecs.MessageHeaderDecoder.ENCODED_LENGTH, hd.blockLength(),
                            hd.version());
                    if (md.mark() == io.aeron.cluster.codecs.SnapshotMark.BEGIN && !throughEnd) {
                        break;
                    }
                    if (md.mark() == io.aeron.cluster.codecs.SnapshotMark.END) {
                        ended = true;
                    }
                }
            }
        }
        final AeronArchive archive = replicaArchive();
        final io.aeron.Aeron aeron = replica.aeron();
        final String channel = "aeron:ipc?term-length=1m";
        final int streamId = (int)d[2];
        try (io.aeron.ExclusivePublication pub = aeron.addExclusivePublication(channel, streamId)) {
            final String recCh = io.aeron.ChannelUri.addSessionId(channel, pub.sessionId());
            final long subscriptionId = archive.startRecording(recCh, streamId,
                    io.aeron.archive.codecs.SourceLocation.LOCAL);
            final org.agrona.concurrent.status.CountersReader counters = aeron.countersReader();
            int counterId;
            final long deadline = System.currentTimeMillis() + 30_000;
            while ((counterId = io.aeron.archive.status.RecordingPos.findCounterIdBySession(counters,
                    pub.sessionId(), archive.archiveId())) == org.agrona.concurrent.status.CountersReader.NULL_COUNTER_ID) {
                if (System.currentTimeMillis() > deadline) {
                    throw new AssertionError("partial-copy rig: the partial copy recording never started");
                }
                Thread.onSpinWait();
            }
            final long recordingId = io.aeron.archive.status.RecordingPos.getRecordingId(counters, counterId);
            for (final byte[] msg : prefix) {
                final UnsafeBuffer ub = new UnsafeBuffer(msg);
                while (pub.offer(ub, 0, msg.length) < 0) {
                    if (System.currentTimeMillis() > deadline) {
                        throw new AssertionError("partial-copy rig: the partial copy offer never went through");
                    }
                    Thread.onSpinWait();
                }
            }
            while (counters.getCounterValue(counterId) < pub.position()) {
                if (System.currentTimeMillis() > deadline) {
                    throw new AssertionError("partial-copy rig: the partial copy was never fully recorded");
                }
                Thread.onSpinWait();
            }
            archive.stopRecording(subscriptionId);
            while (archive.getStopPosition(recordingId) < 0) {
                if (System.currentTimeMillis() > deadline) {
                    throw new AssertionError("partial-copy rig: the partial copy recording never stopped");
                }
                Thread.onSpinWait();
            }
            System.out.println("[rig] partial copy rec=" + recordingId + " of member " + m.id + " snapshot rec="
                    + src + " at " + position + ": " + prefix.size() + " of " + messages.size() + " message(s), "
                    + (throughEnd ? "through END + " + payloadBytes + " B of payload" : "BEGIN only, no END")
                    + ", stopped at " + archive.getStopPosition(recordingId) + " on stream " + streamId);
            return recordingId;
        }
    }

    /** Member {@code m}'s valid service snapshot recording at {@code position}, or -1. */
    long snapshotRecording(final Member m, final long position) {
        for (final long[] e : rig.snapshots(m)) {
            if (e[0] == position) {
                return e[1];
            }
        }
        return -1;
    }

    /**
     * A forged member snapshot, made in place in member {@code m}'s archive segment: one byte of the v4 payload (the
     * low byte of the last applied trade id, payload offset 8: same length, decodes, the genesis field untouched)
     * flipped and the envelope's CRC trailer re-sealed ({@code reseal} false: a TORN copy, the CRC no longer matches).
     * The two rewritten ranges (the image's first bytes, its last bytes) are each found once, contiguous, in the
     * recording's segment file (a data frame never splits them in this rig: its MTU is far above both ranges).
     * Returns the forged image (what the backup will retrieve).
     */
    byte[] forgeMemberSnapshot(final Member m, final long position, final boolean reseal) {
        final long recordingId = snapshotRecording(m, position);
        if (recordingId < 0) {
            throw new AssertionError("forge: member " + m.id + " has no service snapshot at " + position);
        }
        final byte[] image = memberImage(m.id, position);
        final int target = com.openexchange.cluster.SnapshotEnvelope.payloadOffset() + 8;
        final UnsafeBuffer forged = new UnsafeBuffer(Arrays.copyOf(image, image.length));
        forged.putByte(target, (byte)(forged.getByte(target) ^ 0x01));
        if (reseal) {
            new com.openexchange.cluster.SnapshotEnvelope().seal(forged, image.length
                    - com.openexchange.cluster.SnapshotEnvelope.envelopedLength(0));
        }
        final byte[] out = new byte[image.length];
        forged.getBytes(0, out);
        final int head = target + 8;
        final int tail = 24;
        final File[] segments = m.archiveDir().listFiles((d, n) -> n.startsWith(recordingId + "-") && n.endsWith(".rec"));
        if (segments == null || segments.length == 0) {
            throw new AssertionError("forge: no segment file of recording " + recordingId + " in " + m.archiveDir());
        }
        java.util.Arrays.sort(segments);
        final long[] headAt = {-1, -1};
        final long[] tailAt = {-1, -1};
        final byte[] headNeedle = Arrays.copyOf(image, head);
        final byte[] tailNeedle = Arrays.copyOfRange(image, image.length - tail, image.length);
        for (int si = 0; si < segments.length; si++) {
            final byte[] all;
            try {
                all = java.nio.file.Files.readAllBytes(segments[si].toPath());
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
            final int h = indexOf(all, headNeedle);
            if (h >= 0 && headAt[0] < 0) {
                headAt[0] = si;
                headAt[1] = h;
            }
            final int t = indexOf(all, tailNeedle);
            if (t >= 0) {
                tailAt[0] = si;
                tailAt[1] = t;
            }
        }
        if (headAt[0] < 0 || tailAt[0] < 0) {
            throw new AssertionError("forge: member " + m.id + " recording " + recordingId + " at " + position
                    + ": head found " + (headAt[0] >= 0) + ", tail found " + (tailAt[0] >= 0) + " (a frame split them)");
        }
        write(segments[(int)headAt[0]], headAt[1], out, 0, head);
        if (reseal) {
            write(segments[(int)tailAt[0]], tailAt[1], out, image.length - tail, tail);
        }
        System.out.println("[rig] forged member " + m.id + " snapshot rec=" + recordingId + " at " + position + ": byte "
                + target + " flipped, " + (reseal ? "CRC trailer re-sealed" : "CRC NOT re-sealed (a torn copy)")
                + " (head at " + segments[(int)headAt[0]].getName() + ":" + headAt[1] + ", tail at "
                + segments[(int)tailAt[0]].getName() + ":" + tailAt[1] + ")");
        return out;
    }

    private static void write(final File file, final long at, final byte[] bytes, final int from, final int length) {
        try (RandomAccessFile f = new RandomAccessFile(file, "rw")) {
            f.seek(at);
            f.write(bytes, from, length);
            f.getFD().sync();
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static int indexOf(final byte[] hay, final byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= hay.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (hay[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    /**
     * The member service snapshot copy the backup of replica {@code name} retrieved at {@code position}: every message
     * after Aeron's END marker (Aeron writes END before the service's own payload) of the recording its RecordingLog
     * names (service id 0), concatenated as the kit reads them; null when no such entry or recording exists.
     */
    byte[] retrievedCopy(final String name, final long position) {
        long rec = -1;
        final File clusterDir = new File(replicaBase(name), "cluster");
        try (io.aeron.cluster.RecordingLog log = new io.aeron.cluster.RecordingLog(clusterDir, false)) {
            for (final io.aeron.cluster.RecordingLog.Entry e : log.entries()) {
                if (e.type == io.aeron.cluster.RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == 0
                        && e.logPosition == position) {
                    rec = e.recordingId;
                }
            }
        }
        if (rec < 0 || !inReplicaArchive(rec)) {
            return null;
        }
        final long[] d = {-1, -1};
        replicaArchive().listRecording(rec, (a, b, c, ts0, ts1, start, stop, h, i, j, k, l, sid, n, o, q) -> {
            d[0] = start;
            d[1] = stop;
        });
        final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        final boolean[] ended = {false};
        final io.aeron.cluster.codecs.MessageHeaderDecoder hd = new io.aeron.cluster.codecs.MessageHeaderDecoder();
        final io.aeron.cluster.codecs.SnapshotMarkerDecoder md = new io.aeron.cluster.codecs.SnapshotMarkerDecoder();
        new com.openexchange.cluster.shadow.ShadowReplay(replica.aeron(), replicaArchive(), SystemNanoClock.INSTANCE)
                .readAll(rec, d[0], d[1], (buffer, offset, length, header) -> {
                    if (!ended[0]) {
                        if (length >= io.aeron.cluster.codecs.MessageHeaderDecoder.ENCODED_LENGTH) {
                            hd.wrap(buffer, offset);
                            if (hd.schemaId() == io.aeron.cluster.codecs.MessageHeaderDecoder.SCHEMA_ID
                                    && hd.templateId() == io.aeron.cluster.codecs.SnapshotMarkerDecoder.TEMPLATE_ID) {
                                md.wrap(buffer, offset + io.aeron.cluster.codecs.MessageHeaderDecoder.ENCODED_LENGTH,
                                        hd.blockLength(), hd.version());
                                ended[0] = md.mark() == io.aeron.cluster.codecs.SnapshotMark.END;
                            }
                        }
                        return;
                    }
                    {
                        final byte[] b = new byte[length];
                        buffer.getBytes(offset, b);
                        out.writeBytes(b);
                    }
                }, System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
        return out.toByteArray();
    }

    @Override
    public void close() {
        stopReplica();
        rig.close();
    }
}
