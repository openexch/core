// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.application.engine.config.BehaviourTable;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.Market;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.CreateOrderEncoder;
import com.openexchange.core.infrastructure.generated.DepositAckDecoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.GateReason;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.MeCommandOutcomeEncoder;
import com.openexchange.core.infrastructure.generated.MeDispatchBatchDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.OrderType;
import com.openexchange.core.infrastructure.generated.RequestOrderSnapshotEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.Side;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.generated.WithdrawEncoder;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.security.CredentialsSupplier;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared machinery of {@link CoreChunkedRestore100kClusterTest}: one single-node core booted on fixed dirs (cold
 * restart = boot again on the same dirs), TestAuth sessions with a keep-alive once per second in every polling loop
 * (decision 17), the ingress encoders, a lean egress listener that counts acks instead of storing 100k strings,
 * and a stdout/stderr tee that timestamps the service's {@code [SNAPSHOT]} lines. Package-private.
 */
final class CoreRestoreRig {

    static final int PORT_BASE = 20500;
    static final long ONE = FixedPoint.fromDouble(1.0);
    static final long OP_TIMEOUT_MS = 30_000;
    /** Of the limits record: the restore tests rest 100,000 orders. Fits {@link #ME_CAPACITY}, which the rig's FRESH bind
     * records as the ME ledger capacity (the widest the core admits, 2^31 - 1), not a small table. */
    static final int OPEN_ORDERS = 1_000_000;
    static final int ME_CAPACITY = Integer.MAX_VALUE;
    /** The ME wire version the rig's FRESH bind records: the lowest a core admits on a 68 (12). */
    static final int ME_WIRE = 12;
    private static final long[] BASE_PX = {0, 50_000 * ONE, 3_000 * ONE, 150 * ONE, 2 * ONE, ONE};

    private CoreRestoreRig() {
    }

    /** The market a user trades on: every user funds USD and that market's base asset. */
    static int marketOf(final long user) {
        return 1 + (int) (user % 5);
    }

    /** A resting price that never crosses: BUY below the base, SELL above it. */
    static long priceOf(final int market, final boolean buy, final int k) {
        final long step = Math.max(BASE_PX[market] / 1000, V3Genesis.TICK); // a multiple of the genesis tick
        return buy ? BASE_PX[market] - (1 + k) * step : BASE_PX[market] + (1 + k) * step;
    }

    // ---------------------------------------------------------------- node

    static final class Node {
        final ClusterConfig cfg;
        final CoreClusteredService service;
        final ClusteredMediaDriver mediaDriver;
        final ClusteredServiceContainer container;

        Node(final ClusterConfig cfg, final CoreClusteredService service, final ClusteredMediaDriver mediaDriver,
             final ClusteredServiceContainer container) {
            this.cfg = cfg;
            this.service = service;
            this.mediaDriver = mediaDriver;
            this.container = container;
        }

        void close() {
            CloseHelper.quietClose(container);
            CloseHelper.quietClose(mediaDriver);
        }
    }

    /**
     * Boot one member. {@code failFast} replaces the service's halt seam (package-private field, set by reflection
     * before launch) so a refused restore is recorded instead of killing the surefire fork.
     */
    static Node boot(final File baseDir, final String aeronDir, final Runnable failFast) {
        return boot(baseDir, aeronDir, failFast, new CoreClusteredService());
    }

    static Node boot(final File baseDir, final String aeronDir, final Runnable failFast, final CoreClusteredService service) {
        try {
            final Field f = CoreClusteredService.class.getDeclaredField("failFast");
            f.setAccessible(true);
            f.set(service, failFast);
        } catch (final ReflectiveOperationException e) {
            throw new IllegalStateException("cannot swap the failFast seam", e);
        }
        final List<String> hosts = List.of("localhost");
        final ClusterConfig cfg = ClusterConfig.create(TestAuth.memberEnv(), 0, hosts, PORT_BASE, baseDir, service);
        cfg.memberCompat(cfg.memberCompat(), com.openexchange.cluster.MemberCompat.testRefusal("rig"));
        cfg.aeronDirectoryName(aeronDir);
        cfg.idleStrategySupplier(BackoffIdleStrategy::new);
        cfg.errorHandler(Throwable::printStackTrace);
        cfg.consensusModuleContext()
                .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .electionTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2));
        final ClusteredMediaDriver mediaDriver = ClusteredMediaDriver.launch(
                cfg.mediaDriverContext().dirDeleteOnStart(true).dirDeleteOnShutdown(true).mtuLength(8192),
                cfg.archiveContext(), cfg.consensusModuleContext());
        final ClusteredServiceContainer container = ClusteredServiceContainer.launch(cfg.clusteredServiceContext());
        return new Node(cfg, service, mediaDriver, container);
    }

    /** The newest valid service snapshot's recording id, or -1. */
    static long latestServiceSnapshot(final File clusterDir) {
        long id = -1;
        try (RecordingLog log = new RecordingLog(clusterDir, false)) {
            for (final RecordingLog.Entry e : log.entries()) {
                if (e.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && e.isValid && e.serviceId == 0) {
                    id = e.recordingId;
                }
            }
        }
        return id;
    }

    static AeronCluster connect(final String aeronDir, final SessionClass cls, final Listener listener, final long deadlineMs,
                                final long retrySleepMs) throws InterruptedException {
        final CredentialsSupplier credentials = TestAuth.credentials(cls);
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadlineMs) {
            try {
                return AeronCluster.connect(new AeronCluster.Context()
                        .credentialsSupplier(credentials)
                        .egressListener(listener)
                        .egressChannel("aeron:udp?endpoint=localhost:0")
                        .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                        .aeronDirectoryName(aeronDir)
                        .ingressEndpoints(ClusterConfig.ingressEndpoints(List.of("localhost"), PORT_BASE,
                                ClusterConfig.CLIENT_FACING_PORT_OFFSET))
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5)));
            } catch (final RuntimeException e) {
                last = e; // still electing / restoring
                Thread.sleep(retrySleepMs);
            }
        }
        throw new IllegalStateException("could not connect a " + cls + " session", last);
    }

    // ---------------------------------------------------------------- sessions

    /** A client plus its listener and its keep-alive clock. */
    static final class Session {
        final AeronCluster client;
        final Listener in;
        private long lastKeepAliveMs = System.currentTimeMillis();
        private long lastPollMs = System.currentTimeMillis();

        Session(final AeronCluster client, final Listener in) {
            this.client = client;
            this.in = in;
        }

        /**
         * Milliseconds since the last {@link #poll}, i.e. since the last keep-alive this session may have sent. The
         * cluster closes a session that sent nothing for its session timeout, and drops what is offered after that.
         */
        long idleMs() {
            return System.currentTimeMillis() - lastPollMs;
        }

        /** The cluster closed this session (a CLOSED session event was polled, or the client closed itself). */
        boolean closed() {
            return client.isClosed() || in.closedBy != null;
        }

        int poll() {
            final int n = client.pollEgress();
            final long now = System.currentTimeMillis();
            lastPollMs = now;
            if (now - lastKeepAliveMs >= 1_000) {
                client.sendKeepAlive();
                lastKeepAliveMs = now;
            }
            return n;
        }
    }

    /** Poll every session (egress + keep-alive) until {@code done} holds; fail with {@code why} at the deadline. */
    static void await(final List<Session> sessions, final java.util.function.BooleanSupplier done, final long deadlineMs,
                      final String why) {
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        while (!done.getAsBoolean()) {
            if (System.currentTimeMillis() > deadlineMs) {
                throw new AssertionError(why);
            }
            int work = 0;
            for (final Session s : sessions) {
                work += s.poll();
            }
            idle.idle(work);
        }
    }

    /** Poll every session (egress + keep-alive) until the wall clock reaches {@code untilMs}. */
    static void pollUntil(final List<Session> sessions, final long untilMs) {
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() < untilMs) {
            int work = 0;
            for (final Session s : sessions) {
                work += s.poll();
            }
            idle.idle(work);
        }
    }

    /** Offer until accepted, polling every session meanwhile (back pressure must not starve egress or keep-alives). */
    static void offer(final Session to, final UnsafeBuffer buf, final int length, final List<Session> all) {
        final long deadline = System.currentTimeMillis() + OP_TIMEOUT_MS;
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        long result;
        while ((result = to.client.offer(buf, 0, length)) <= 0) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("offer not accepted within " + OP_TIMEOUT_MS + " ms (last result "
                        + io.aeron.Publication.errorString(result) + ", session " + to.client.clusterSessionId()
                        + " closed=" + to.client.isClosed() + " ingressConnected="
                        + to.client.ingressPublication().isConnected() + " egressConnected="
                        + to.client.egressSubscription().isConnected() + ")");
            }
            for (final Session s : all) {
                s.poll();
            }
            idle.idle();
        }
    }

    static void register(final Session s, final SessionClass cls, final boolean settlements, final boolean dispatch,
                         final List<Session> all) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        final int len = TestAuth.encodeRegisterSession(buf, 0x8E6L, cls, true, true, false, settlements, false, false, dispatch, false);
        offer(s, buf, len, all);
        await(all, () -> s.in.registered.get() > 0, System.currentTimeMillis() + OP_TIMEOUT_MS,
                cls + " RegisterSession must be acked (AdminAck ref=80)");
    }

    /**
     * What stands for a running match engine: a registered forwarder and a registered bridge. Without both the core
     * closes its global gate after five seconds of log time, so a rig that places orders keeps them polled. The bridge
     * takes an identity of its own, because the one of a bridge that was not closed yet is still held.
     */
    static void registerServices(final Session forwarder, final Session bridge, final List<Session> all) {
        register(forwarder, SessionClass.FORWARDER, false, false, all);
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        offer(bridge, buf, TestAuth.encodeRegisterSession(buf, 0x8E6L, SessionClass.BRIDGE,
                1_000_000L + bridge.client.clusterSessionId(), true, true, false, true, false, false, false, false), all);
        await(all, () -> bridge.in.registered.get() > 0, System.currentTimeMillis() + OP_TIMEOUT_MS,
                "the BRIDGE RegisterSession must be acked");
    }

    /**
     * Binds the ME epoch {@code genesis} through the registered BRIDGE session {@code bridge}: the FRESH 68 at
     * journalSeq 1, then a QueryFeedPosition on the same session, answered after the 68 applied. Returns once the
     * report names the bound epoch, so an ADMIN OPEN offered after this call is in the log after the bind.
     */
    static void bindMe(final Session bridge, final long genesis, final List<Session> all) {
        final Encoders enc = new Encoders();
        offer(bridge, enc.buf, enc.meFresh(genesis), all);
        final long corr = 0xB1D0L + BIND_QUERIES.incrementAndGet();
        offer(bridge, enc.buf, enc.feedQuery(corr), all);
        await(all, () -> bridge.in.count(f -> f.startsWith("FEEDPOS corr=" + corr + " ")) > 0,
                System.currentTimeMillis() + OP_TIMEOUT_MS, "the bind's feed report must arrive");
        final String report = bridge.in.frames.stream().filter(f -> f.startsWith("FEEDPOS corr=" + corr + " ")).findFirst()
                .orElseThrow();
        if (!report.contains(" epoch=" + genesis + " ") || !report.contains(" halted=FALSE")) {
            throw new AssertionError("the FRESH 68 must bind epoch " + genesis + ": " + report);
        }
    }

    private static final AtomicInteger BIND_QUERIES = new AtomicInteger();

    /**
     * The behaviour-5 genesis for a test that drives its own raw clients: a short-lived ADMIN session through the
     * driver {@code aeronDir} and {@code ingressEndpoints} offers the CoreConfig ADOPT of {@code genesis} and the
     * limits record, waits for both and closes (nothing moves money before them).
     */
    static void adoptOnce(final String aeronDir, final String ingressEndpoints, final long genesis) throws InterruptedException {
        final Listener in = new Listener();
        final AeronCluster client = rawConnect(aeronDir, ingressEndpoints, SessionClass.ADMIN, in);
        try {
            final Session admin = new Session(client, in);
            final List<Session> all = List.of(admin);
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);
            offer(admin, buf, Encoders.coreConfig(buf, 0x70L, 1, genesis), all);
            offer(admin, buf, limits(buf, 0x77L), all);
            await(all, () -> in.count(f -> f.startsWith("ADMINACK ref=70 result=ADOPTED")) > 0
                            && in.count(f -> f.startsWith("ADMINACK ref=77 result=ACCEPTED")) > 0,
                    System.currentTimeMillis() + OP_TIMEOUT_MS, "the genesis CoreConfig and the limits record must be taken");
        } finally {
            CloseHelper.quietClose(client);
        }
    }

    /**
     * {@link #adoptOnce}, then the ME epoch bound through a short-lived registered BRIDGE session ({@link #bindMe}),
     * closed afterwards (a BRIDGE identity is exclusive, so the test's own BRIDGE registers after it). GLOBAL opens
     * only on a bound epoch; the test's own ADMIN OPEN comes after this returns.
     */
    static void adoptAndBindOnce(final String aeronDir, final String ingressEndpoints, final long genesis)
            throws InterruptedException {
        adoptOnce(aeronDir, ingressEndpoints, genesis);
        final Listener in = new Listener();
        final AeronCluster client = rawConnect(aeronDir, ingressEndpoints, SessionClass.BRIDGE, in);
        try {
            final Session bridge = new Session(client, in);
            final List<Session> all = List.of(bridge);
            register(bridge, SessionClass.BRIDGE, true, false, all);
            bindMe(bridge, genesis, all);
        } finally {
            CloseHelper.quietClose(client);
        }
    }

    /**
     * What an operator does after a cold start without a match engine and a money projector: passes the three parts of
     * the start check through a short-lived ADMIN session. Returns once no check is open; at once when none was.
     */
    static void passStartCheck(final String aeronDir, final String ingressEndpoints) throws InterruptedException {
        passStartCheck(aeronDir, ingressEndpoints, com.openexchange.core.infrastructure.generated.StartCheckPart.MATCH,
                com.openexchange.core.infrastructure.generated.StartCheckPart.MONEY,
                com.openexchange.core.infrastructure.generated.StartCheckPart.OPERATOR);
    }

    /** Some of the parts, in this order. Without the last one, OPERATOR, the check stays open. */
    static void passStartCheck(final String aeronDir, final String ingressEndpoints,
                               final com.openexchange.core.infrastructure.generated.StartCheckPart... parts) throws InterruptedException {
        final Listener in = new Listener();
        final AeronCluster client = rawConnect(aeronDir, ingressEndpoints, SessionClass.ADMIN, in);
        try {
            final Session admin = new Session(client, in);
            final List<Session> all = List.of(admin);
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
            offer(admin, buf, TestAuth.encodeRegisterSession(buf, 0x8E6L, SessionClass.ADMIN, true, true, false, false, false,
                    false, false, true), all);
            await(all, () -> in.newestStartCheck != null, System.currentTimeMillis() + OP_TIMEOUT_MS,
                    "the registration must be told the start check");
            final long[] check = in.newestStartCheck;
            if (check.length != 0) {
                for (final var part : parts) {
                    offer(admin, buf, MessageHeaderEncoder.ENCODED_LENGTH
                            + new com.openexchange.core.infrastructure.generated.StartCheckPassEncoder()
                                    .wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder()).correlationId(0x84L)
                                    .term(check[0]).checkTimeUs(check[1]).part(part).neverReadHead(0L).encodedLength(), all);
                }
            }
            final boolean ends = parts[parts.length - 1] == com.openexchange.core.infrastructure.generated.StartCheckPart.OPERATOR;
            await(all, () -> in.newestStartCheck.length == 0 || !ends && in.count(f -> f.startsWith("ADMINACK ref=84 ")) == parts.length,
                    System.currentTimeMillis() + OP_TIMEOUT_MS, "the operator's passes must end the start check");
        } finally {
            CloseHelper.quietClose(client);
        }
    }

    private static AeronCluster rawConnect(final String aeronDir, final String ingressEndpoints, final SessionClass cls,
                                           final Listener in) throws InterruptedException {
        final long deadline = System.currentTimeMillis() + 60_000;
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                return AeronCluster.connect(new AeronCluster.Context()
                        .credentialsSupplier(TestAuth.credentials(cls))
                        .egressListener(in)
                        .egressChannel("aeron:udp?endpoint=localhost:0")
                        .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                        .aeronDirectoryName(aeronDir)
                        .ingressEndpoints(ingressEndpoints)
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5))
                        .newLeaderTimeoutNs(TimeUnit.SECONDS.toNanos(10)));
            } catch (final RuntimeException e) {
                last = e;
                Thread.sleep(250);
            }
        }
        throw new IllegalStateException("could not connect a " + cls + " session", last);
    }

    // ---------------------------------------------------------------- encoders

    /** {@link Encoders#limits(long)} in the caller's own buffer. */
    static int limits(final org.agrona.MutableDirectBuffer into, final long corr) {
        final Encoders enc = new Encoders();
        final int length = enc.limits(corr);
        into.putBytes(0, enc.buf, 0, length);
        return length;
    }

    static final class Encoders {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
        private final MessageHeaderEncoder header = new MessageHeaderEncoder();
        private final DepositEncoder deposit = new DepositEncoder();
        private final WithdrawEncoder withdraw = new WithdrawEncoder();
        private final CreateOrderEncoder create = new CreateOrderEncoder();
        private final OrderEntryGateEncoder gate = new OrderEntryGateEncoder();
        private final MeCommandOutcomeEncoder outcome = new MeCommandOutcomeEncoder();
        private final RequestOrderSnapshotEncoder query = new RequestOrderSnapshotEncoder();

        int deposit(final long corr, final long user, final int asset, final long amount) {
            return deposit(corr, user, asset, amount, 0, 0);
        }

        /** A deposit with its requestId (0/0: none, so it never dedupes). */
        int deposit(final long corr, final long user, final int asset, final long amount, final long requestHigh,
                    final long requestLow) {
            deposit.wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(user).assetId(asset).amount(amount)
                    .requestIdHigh(requestHigh).requestIdLow(requestLow);
            return MessageHeaderEncoder.ENCODED_LENGTH + deposit.encodedLength();
        }

        /** A withdrawal with its requestId. */
        int withdraw(final long corr, final long user, final int asset, final long amount, final long requestHigh,
                     final long requestLow) {
            withdraw.wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(user).assetId(asset).amount(amount)
                    .requestIdHigh(requestHigh).requestIdLow(requestLow);
            return MessageHeaderEncoder.ENCODED_LENGTH + withdraw.encodedLength();
        }

        int gateOpen(final long corr) {
            gate.wrapAndApplyHeader(buf, 0, header).correlationId(corr).marketId(0).state(GateState.OPEN).reason(GateReason.ADMIN);
            return MessageHeaderEncoder.ENCODED_LENGTH + gate.encodedLength();
        }

        int limit(final long corr, final long user, final long requestLow, final int market, final boolean buy, final long price,
                  final long qty, final TimeInForce tif, final long expiresAtUs) {
            create.wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(user).clientOrderIdHigh(0).clientOrderIdLow(0)
                    .requestIdHigh(0x100L).requestIdLow(requestLow).marketId(market).side(buy ? Side.BUY : Side.SELL)
                    .orderType(OrderType.LIMIT).timeInForce(tif).price(price).quantity(qty).budget(0).stopPrice(0)
                    .trailingDelta(0).displayQty(0).expiresAtUs(expiresAtUs);
            create.flags().clear();
            return MessageHeaderEncoder.ENCODED_LENGTH + create.encodedLength();
        }

        /** The ADMIN limits record. */
        int limits(final long corr, final long version, final long orderTtlMs, final long moneyTtlMs,
                   final int ringCapacity) {
            return limits(corr, version, orderTtlMs, moneyTtlMs, ringCapacity, com.openexchange.core.determinism.V3Genesis.REMEMBERED);
        }

        /** The limits record a genesis needs before the first deposit. */
        int limits(final long corr) {
            return limits(corr, 1, 60_000L, 900_000L, 65_536);
        }

        int limits(final long corr, final long version, final long orderTtlMs, final long moneyTtlMs,
                   final int ringCapacity, final int maxRemembered) {
            final com.openexchange.core.infrastructure.generated.CoreLimitsSetEncoder e =
                    new com.openexchange.core.infrastructure.generated.CoreLimitsSetEncoder().wrapAndApplyHeader(buf, 0, header)
                            .correlationId(corr).configVersion(version).orderRequestTtlMs(orderTtlMs).moneyRequestTtlMs(moneyTtlMs)
                            .orderEventRingCapacity(ringCapacity).maxRememberedRequests(maxRemembered)
                            .maxUsers(com.openexchange.core.determinism.V3Genesis.USERS)
                            .maxOpenOrders(OPEN_ORDERS);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        }

        int orderEvents(final long corr, final long fromEventSeq, final int maxEvents) {
            final com.openexchange.core.infrastructure.generated.RequestOrderEventsEncoder e =
                    new com.openexchange.core.infrastructure.generated.RequestOrderEventsEncoder().wrapAndApplyHeader(buf, 0, header)
                            .correlationId(corr).fromEventSeq(fromEventSeq).maxEvents(maxEvents);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        }

        int coreConfigRequest(final long corr) {
            final com.openexchange.core.infrastructure.generated.RequestCoreConfigEncoder e =
                    new com.openexchange.core.infrastructure.generated.RequestCoreConfigEncoder().wrapAndApplyHeader(buf, 0, header)
                            .correlationId(corr);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        }

        /**
         * MeCommandOutcome APPLIED for (orderId, attempt 0, CREATE) carrying the ME leg id, as the ME journal entry
         * {@code journalSeq} of the epoch {@code genesis} (the exactly-next entry after the bind, which is 1).
         */
        int createApplied(final long orderId, final long user, final int market, final long legId, final long genesis,
                          final long journalSeq) {
            outcome.wrapAndApplyHeader(buf, 0, header).egressSeq(journalSeq).commandIdHigh(orderId).commandIdLow(0L).userId(user)
                    .omsOrderId(orderId).oldOrderId(0).price(0).quantity(0).budget(0).marketId(market).commandKind((short) 0)
                    .orderType((short) 0).orderSide((short) 0).appliedPosition(journalSeq).meTimestampUs(1L).orderId(legId).status(0)
                    .reason(0).oldCancelled((short) 0).result(0).meEpoch(genesis).journalSeq(journalSeq).timeInForce((short) 0)
                    .expectedOldRemaining(0).ledgerSize(1).ledgerCapacity(ME_CAPACITY).behaviorVersion(2);
            return MessageHeaderEncoder.ENCODED_LENGTH + outcome.encodedLength();
        }

        /**
         * An ADMIN CoreConfig (every market and asset, the rig's ticks and bands) at config {@code version} and
         * behaviour 5 (the only behaviour the jar runs), into {@code into} (a CoreConfig does not fit {@link #buf}).
         * Version 1 is the ADOPT of {@code genesis}; a later version is an ACCEPT of the adopted genesis at the same
         * behaviour.
         */
        static int coreConfig(final UnsafeBuffer into, final long corr, final long version, final long genesis) {
            final com.openexchange.core.infrastructure.generated.CoreConfigEncoder e =
                    new com.openexchange.core.infrastructure.generated.CoreConfigEncoder()
                            .wrapAndApplyHeader(into, 0, new MessageHeaderEncoder()).correlationId(corr)
                            .configVersion(version).behaviorVersion(BehaviourTable.CURRENT.oldest().behaviour()).genesisId(genesis).maxWireVersion(com.openexchange.core.infrastructure.generated.MessageHeaderEncoder.SCHEMA_VERSION);
            final com.openexchange.core.infrastructure.generated.CoreConfigEncoder.MarketsEncoder m =
                    e.marketsCount(Market.ALL.length);
            for (final Market d : Market.ALL) {
                m.next().marketId(d.marketId()).symbol(d.symbol()).baseAssetId(d.baseAsset().id())
                        .quoteAssetId(d.quoteAsset().id()).tickSize(V3Genesis.TICK).minPrice(V3Genesis.TICK).maxPrice(1_000_000_000_000_000L)
                        .lotSize(1);
            }
            final com.openexchange.core.infrastructure.generated.CoreConfigEncoder.AssetsEncoder a =
                    e.assetsCount(Asset.values().length);
            for (final Asset d : Asset.values()) {
                a.next().assetId(d.id()).code(d.name()).scale((short)8);
            }
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        }

        /**
         * The ME's FRESH MeEngineConfig (68) at journalSeq 1 binding {@code genesis} (the genesisId the CoreConfig
         * adopted) with the widest ledger capacity, so no rig's open orders trip the capacity rule. Behaviour 5 binds
         * the epoch with it, and GLOBAL opens only on a bound epoch.
         */
        int meFresh(final long genesis) {
            final com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder e =
                    new com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder();
            e.wrapAndApplyHeader(buf, 0, header)
                    .egressSeq(1).journalSeq(1).meEpoch(genesis).configVersion(1).behaviorVersion(2)
                    .ledgerCapacity(ME_CAPACITY).maxWireVersion(ME_WIRE)
                    .decision(com.openexchange.core.infrastructure.generated.ConfigDecision.FRESH);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        }

        int feedQuery(final long corr) {
            final com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder e =
                    new com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, header)
                            .correlationId(corr);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
        }

        int orderSnapshot(final long corr, final long user) {
            query.wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(user).fromOrderId(0);
            return MessageHeaderEncoder.ENCODED_LENGTH + query.encodedLength();
        }
    }

    static int baseAssetOf(final int market) {
        return Market.fromId(market).baseAsset().id();
    }

    static int usd() {
        return Asset.USD.id();
    }

    // ---------------------------------------------------------------- egress

    /** One deposit ack as {@link Listener#depositTap} sees it. */
    @FunctionalInterface
    interface DepositAckTap {
        void onDepositAck(long correlationId, boolean duplicate);
    }

    /** Counts acks and rejects; keeps only the rare frames as text. Decoded on the polling thread. */
    static final class Listener implements EgressListener {
        final AtomicInteger registered = new AtomicInteger();
        int acks;
        int rejects;
        long lastAckOrderId;
        long lastAckAtUs;
        String lastAckStatus;
        String firstReject;
        /** Every OrderReject as {@code "ref=<template> reason=<reason> corr=<correlationId>"}, in arrival order. */
        final List<String> rejectTexts = new CopyOnWriteArrayList<>();
        /** {term, checkTimeUs} of the newest open start check, empty when none is open, null before the core told it. */
        volatile long[] newestStartCheck;
        long lastDepositAckCorr = -1;
        /** The highest deposit ack correlation id (a replayed ack of an older deposit does not lower it). */
        long maxDepositAckCorr = -1;
        /** Deposits refused with START_CHECK and not answered otherwise since: nothing was booked, their sender sends them again. */
        final java.util.Set<Long> waitingDeposits = new java.util.LinkedHashSet<>();
        /** Refused ones that were sent again and have no answer yet. */
        private final java.util.Set<Long> sentAgain = new java.util.HashSet<>();
        private long sentAgainNs;
        private long waitingSinceNs;

        /**
         * After a leader change, or a start from its own disk, the core refuses deposits until the start check's money
         * part passed. The refused ones go out again by correlation id, each only after its answer came, so none is ever
         * booked twice. These stories have no projector: when nobody answered for three seconds, {@code operator} passes
         * the check. False once every refused deposit is booked.
         */
        boolean depositsWait(final java.util.function.LongConsumer send, final Runnable operator) {
            if (waitingDeposits.isEmpty() && sentAgain.isEmpty()) {
                waitingSinceNs = 0;
                return false;
            }
            final long now = System.nanoTime();
            if (waitingSinceNs == 0) {
                waitingSinceNs = now;
            } else if (now - waitingSinceNs > 3_000_000_000L) {
                System.out.println("[rig] " + (waitingDeposits.size() + sentAgain.size())
                        + " deposits wait for the start check: the operator passes it");
                operator.run();
                waitingSinceNs = System.nanoTime();
            }
            if (!waitingDeposits.isEmpty() && now - sentAgainNs > 20_000_000L) {
                final List<Long> again = new ArrayList<>(waitingDeposits);
                waitingDeposits.clear();
                sentAgain.addAll(again);
                again.stream().sorted().forEach(send::accept);
                sentAgainNs = System.nanoTime();
            }
            return true;
        }
        int depositAcks;
        /** Deposit acks with the replay flag: the stored decision of a requestId already applied. */
        int depositDuplicates;
        /** Sees every deposit ack's correlation id and replay flag (null: none); runs on the polling thread. */
        DepositAckTap depositTap;
        /** The newest {@code newAvailable} per {@code userId * 64 + assetId}. */
        final java.util.Map<Long, Long> availableByUserAsset = new java.util.concurrent.ConcurrentHashMap<>();
        final List<String> frames = new CopyOnWriteArrayList<>();
        final List<long[]> snapshotEnds = new CopyOnWriteArrayList<>(); // {corr, entryCount, nextOrderId, arrivedNs}
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final OrderAckDecoder ack = new OrderAckDecoder();
        private final OrderRejectDecoder reject = new OrderRejectDecoder();
        private final MeDispatchDecoder dispatch = new MeDispatchDecoder();
        private final MeDispatchBatchDecoder dispatchBatch = new MeDispatchBatchDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final DepositAckDecoder depositAck = new DepositAckDecoder();
        private final OrderSnapshotEndDecoder snapshotEnd = new OrderSnapshotEndDecoder();

        /** The detail of the CLOSED session event the cluster sent this session (null: none). */
        String closedBy;

        @Override
        public void onSessionEvent(final long correlationId, final long clusterSessionId, final long leadershipTermId,
                                   final int leaderMemberId, final io.aeron.cluster.codecs.EventCode code,
                                   final String detail) {
            if (code == io.aeron.cluster.codecs.EventCode.CLOSED) {
                closedBy = detail;
                System.out.println("[rig] the cluster closed session " + clusterSessionId + ": " + detail);
            }
        }

        public void onMessage(final long sessionId, final long timestamp, final DirectBuffer buffer, final int offset, final int length,
                              final io.aeron.logbuffer.Header h) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case OrderAckDecoder.TEMPLATE_ID:
                    ack.wrapAndApplyHeader(buffer, offset, header);
                    acks++;
                    lastAckOrderId = ack.orderId();
                    lastAckAtUs = ack.acceptedAtUs();
                    lastAckStatus = String.valueOf(ack.status());
                    break;
                case OrderRejectDecoder.TEMPLATE_ID:
                    reject.wrapAndApplyHeader(buffer, offset, header);
                    rejects++;
                    rejectTexts.add("ref=" + reject.refTemplateId() + " reason=" + reject.reason() + " corr="
                            + reject.correlationId());
                    if (firstReject == null) {
                        firstReject = "REJECT " + rejectTexts.get(rejectTexts.size() - 1);
                    }
                    break;
                case MeDispatchDecoder.TEMPLATE_ID:
                    dispatch.wrapAndApplyHeader(buffer, offset, header);
                    frames.add("DISPATCH seq=" + dispatch.dispatchSeq() + " id=" + dispatch.commandIdHigh() + "/" + dispatch.commandIdLow()
                            + " kind=" + dispatch.kind() + " order=" + dispatch.omsOrderId() + " old=" + dispatch.oldOrderId()
                            + " at=" + System.currentTimeMillis());
                    break;
                case MeDispatchBatchDecoder.TEMPLATE_ID:
                    dispatchBatch.wrapAndApplyHeader(buffer, offset, header);
                    for (final MeDispatchBatchDecoder.DispatchesDecoder d : dispatchBatch.dispatches()) {
                        frames.add("DISPATCH seq=" + d.dispatchSeq() + " id=" + d.commandIdHigh() + "/" + d.commandIdLow()
                                + " kind=" + d.kind() + " order=" + d.omsOrderId() + " old=" + d.oldOrderId()
                                + " at=" + System.currentTimeMillis());
                    }
                    break;
                case AdminAckDecoder.TEMPLATE_ID:
                    adminAck.wrapAndApplyHeader(buffer, offset, header);
                    if (adminAck.refTemplateId() == 80) {
                        registered.incrementAndGet();
                    }
                    frames.add("ADMINACK ref=" + adminAck.refTemplateId() + " result=" + adminAck.result() + " reason="
                            + adminAckReason(adminAck.reason()));
                    break;
                case com.openexchange.core.infrastructure.generated.DepositRejectDecoder.TEMPLATE_ID: {
                    final var refused = new com.openexchange.core.infrastructure.generated.DepositRejectDecoder()
                            .wrapAndApplyHeader(buffer, offset, header);
                    if (refused.reason() == com.openexchange.core.infrastructure.generated.RejectReason.START_CHECK) {
                        sentAgain.remove(refused.correlationId());
                        waitingDeposits.add(refused.correlationId());
                    }
                    break;
                }
                case DepositAckDecoder.TEMPLATE_ID:
                    depositAck.wrapAndApplyHeader(buffer, offset, header);
                    if (depositAck.correlationId() != 0) {
                        lastDepositAckCorr = depositAck.correlationId();
                    }
                    sentAgain.remove(depositAck.correlationId());
                    waitingDeposits.remove(depositAck.correlationId());
                    depositAcks++;
                    if (depositAck.duplicate() == com.openexchange.core.infrastructure.generated.BoolFlag.TRUE) {
                        depositDuplicates++;
                    }
                    if (depositAck.correlationId() > maxDepositAckCorr) {
                        maxDepositAckCorr = depositAck.correlationId();
                    }
                    if (depositTap != null) {
                        depositTap.onDepositAck(depositAck.correlationId(),
                                depositAck.duplicate() == com.openexchange.core.infrastructure.generated.BoolFlag.TRUE);
                    }
                    availableByUserAsset.put(depositAck.userId() * 64 + depositAck.assetId(), depositAck.newAvailable());
                    break;
                case com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder.TEMPLATE_ID: {
                    final com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder r =
                            new com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder()
                                    .wrapAndApplyHeader(buffer, offset, header);
                    frames.add("FEEDPOS corr=" + r.correlationId() + " epoch=" + r.meEpoch() + " jseq="
                            + r.lastAppliedJournalSeq() + " halted=" + r.feedHalted() + " reason=" + r.haltReason());
                    break;
                }
                case com.openexchange.core.infrastructure.generated.StartCheckStateDecoder.TEMPLATE_ID: {
                    long[] newest = {};
                    for (final var c : new com.openexchange.core.infrastructure.generated.StartCheckStateDecoder()
                            .wrapAndApplyHeader(buffer, offset, header).checks()) {
                        newest = new long[] {c.term(), c.checkTimeUs()};
                    }
                    newestStartCheck = newest;
                    break;
                }
                case OrderSnapshotEndDecoder.TEMPLATE_ID:
                    snapshotEnd.wrapAndApplyHeader(buffer, offset, header);
                    snapshotEnds.add(new long[] {snapshotEnd.correlationId(), snapshotEnd.entryCount(), snapshotEnd.nextOrderId(),
                            System.nanoTime()});
                    break;
                default:
                    break;
            }
        }

        private static String adminAckReason(final short code) {
            return String.valueOf(com.openexchange.core.infrastructure.generated.CoreRejectReason.get(code));
        }

        long[] snapshotEnd(final long corr) {
            for (final long[] e : snapshotEnds) {
                if (e[0] == corr) {
                    return e;
                }
            }
            return null;
        }

        long count(final java.util.function.Predicate<String> match) {
            return frames.stream().filter(match).count();
        }
    }

    // ---------------------------------------------------------------- stdout / stderr tee

    /** Records every printed line containing a marker, with the nanoTime it was printed at. */
    static final class Tee extends PrintStream {
        final List<String> lines = new CopyOnWriteArrayList<>();
        final List<Long> at = new CopyOnWriteArrayList<>();
        /** A line with any of them is recorded. */
        private final String[] markers;

        Tee(final PrintStream target, final String... markers) {
            super(target, true);
            this.markers = markers;
        }

        private boolean marked(final String x) {
            for (final String marker : markers) {
                if (x.contains(marker)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void println(final String x) {
            if (x != null && marked(x)) {
                lines.add(x);
                at.add(System.nanoTime());
            }
            super.println(x);
        }

        @Override
        public void println(final Object x) {
            final String s = String.valueOf(x);
            if (marked(s)) {
                lines.add(s);
                at.add(System.nanoTime());
            }
            super.println(x);
        }

        void clear() {
            lines.clear();
            at.clear();
        }

        /** Index of the first recorded line containing {@code needle}, or -1. */
        int first(final String needle) {
            for (int i = 0; i < lines.size(); i++) {
                if (lines.get(i).contains(needle)) {
                    return i;
                }
            }
            return -1;
        }

        List<String> all(final String needle) {
            final List<String> out = new ArrayList<>();
            for (final String l : lines) {
                if (l.contains(needle)) {
                    out.add(l);
                }
            }
            return out;
        }
    }
}
