// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.Market;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.CoreConfigEncoder;
import com.openexchange.core.infrastructure.generated.CoreLimitsSetEncoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateBatchDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.ConfigDecision;
import com.openexchange.core.infrastructure.generated.CreateOrderEncoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.EgressChannelsEncoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.GateReason;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateEncoder;
import com.openexchange.core.infrastructure.generated.OrderType;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.Side;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * CoreDump against a real single-node core cluster in both driver modes. The cluster's own media driver stands in
 * for the box's aeronmd: the external run attaches to it through its directory, the embedded run launches the
 * tool's own driver. Both must print the same snapshot; the embedded run must leave no directory behind, and the
 * external run must start no driver at all.
 *
 * <p>The external run's driver launcher fails the test the moment it is called, the same as a box with no tmpfs
 * for the tool. The control ({@link #externalCheckCatchesAnIgnoredSwitch}) proves that check bites: a build that
 * ignores the switch (always embedded) fails with {@link #EMBEDDED_IN_EXTERNAL}. Running the suite with
 * {@code -Dcoredump.test.ignoreSwitch=true} puts that build under the external test itself, to watch it fail.</p>
 */
public class CoreDumpDriverModeTest {

    static final String EMBEDDED_IN_EXTERNAL = "CoreDump started an embedded driver in external mode";

    private static final String TOOL_SECRET = "44".repeat(32);
    /** The ADMIN key that sends the genesis CoreConfig: under behaviour 5 no deposit applies before it. */
    private static final String ADMIN_SECRET = "55".repeat(32);
    /** The BRIDGE key that binds the ME epoch (the gate opens only on a bound epoch). */
    private static final String BRIDGE_SECRET = "66".repeat(32);
    /** The GATEWAY key that rests USER_B's order: its hold is the dump's hold row. */
    private static final String GATEWAY_SECRET = "77".repeat(32);
    /** The member's own REPLICA key: what it presents to its peers' archives. */
    private static final String MEMBER_SECRET = "88".repeat(32);
    /** The FORWARDER key: without a forwarder and a bridge the global gate closes. */
    private static final String FORWARDER_SECRET = "aa".repeat(32);
    private static final String LIMITED_TOOL_SECRET = "99".repeat(32);
    /** The genesis id the genesis CoreConfig records and the ME bind names. */
    private static final long GENESIS_ID = 0x5EEDL;
    private static final int CORE_PORT_BASE = 24600;
    private static final long USER_A = 700001L;
    private static final long USER_B = 700002L;

    /** The driver choice as the tool takes it; the ignored-switch build replaces it with embedded. */
    private static final UnaryOperator<CoreDumpDriver> REAL_BUILD = d -> d;
    private static final UnaryOperator<CoreDumpDriver> SWITCH_IGNORED = d -> CoreDumpDriver.parse("embedded", null);

    /** The tool's environment: a TOOL key in CORE_AUTH_CREDENTIAL, like any tool. */
    static final java.util.Map<String, String> TOOL_ENV =
            java.util.Map.of("CORE_AUTH_CREDENTIAL", "2:TOOL:" + TOOL_SECRET);
    /** The in-JVM member's environment: the key table and its own REPLICA key. */
    private static final java.util.Map<String, String> MEMBER_ENV = java.util.Map.of(
            "CORE_AUTH_KEYS", "1:ADMIN:" + ADMIN_SECRET + "::users=*;2:TOOL:" + TOOL_SECRET + "::users=*;3:BRIDGE:"
                    + BRIDGE_SECRET + "::users=*;4:GATEWAY:" + GATEWAY_SECRET + "::users=*;5:REPLICA:" + MEMBER_SECRET
                    + "::users=*;6:TOOL:" + LIMITED_TOOL_SECRET + "::users=" + USER_A
                    + ";7:FORWARDER:" + FORWARDER_SECRET + "::users=*",
            "CORE_AUTH_CREDENTIAL", "5:REPLICA:" + MEMBER_SECRET);

    private static File tmp;
    private static String clusterDriverDir;
    private static ClusteredMediaDriver coreDriver;
    private static ClusteredServiceContainer coreContainer;
    /** What stands for a running match engine: one FORWARDER and one BRIDGE session, kept alive for the whole class. */
    private static final java.util.List<FundingClient> SERVICES = new java.util.ArrayList<>();
    private static volatile boolean servicesStop;
    private static Thread services;

    @BeforeClass
    public static void startClusterAndFund() {
        tmp = new File(System.getProperty("java.io.tmpdir"), "coredump-driver-" + CORE_PORT_BASE);
        IoUtil.delete(tmp, true);
        final ClusterConfig cfg = ClusterConfig.create(MEMBER_ENV::get, 0, List.of("localhost"), CORE_PORT_BASE,
                new File(tmp, "node0"), new CoreClusteredService());
        cfg.memberCompat(cfg.memberCompat(), com.openexchange.cluster.MemberCompat.testRefusal("rig"));
        clusterDriverDir = new File(tmp, "core-driver").getAbsolutePath();
        cfg.aeronDirectoryName(clusterDriverDir);
        cfg.idleStrategySupplier(BackoffIdleStrategy::new);
        cfg.errorHandler(Throwable::printStackTrace);
        cfg.consensusModuleContext()
                .ingressChannel("aeron:udp?term-length=4m|mtu=8192")
                .sessionTimeoutNs(TimeUnit.SECONDS.toNanos(5))
                .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .electionTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2));
        coreDriver = ClusteredMediaDriver.launch(
                cfg.mediaDriverContext().dirDeleteOnStart(true).dirDeleteOnShutdown(true),
                cfg.archiveContext(),
                cfg.consensusModuleContext());
        coreContainer = ClusteredServiceContainer.launch(cfg.clusteredServiceContext());

        try (FundingClient admin = new FundingClient(clusterDriverDir, SessionClass.ADMIN, 1, ADMIN_SECRET)) {
            admin.genesis();
            admin.awaitAtLeast(admin.adopted, 1, "the genesis CoreConfig ADOPTED");
            admin.limits();
            admin.awaitAtLeast(admin.limitsAccepted, 1, "the limits record accepted (no deposit is taken before it)");
        }
        try (FundingClient funding = new FundingClient(clusterDriverDir, SessionClass.TOOL, 2, TOOL_SECRET)) {
            // The live BalanceUpdate is a broadcast: a session receives it only once registered for it.
            funding.register(SessionClass.TOOL);
            funding.awaitAtLeast(funding.registered, 1, "the TOOL RegisterSession accepted");
            funding.deposit(USER_A, Asset.BTC.id(), FixedPoint.fromDouble(1.5));
            funding.deposit(USER_B, Asset.USD.id(), FixedPoint.fromDouble(50000.0));
            funding.awaitAtLeast(funding.balanceUpdates, 2, "deposit balance updates");
        }
        // one resting order of USER_B: bind the ME epoch, open the gate, then the create takes the order's hold
        final FundingClient forwarder = new FundingClient(clusterDriverDir, SessionClass.FORWARDER, 7, FORWARDER_SECRET);
        SERVICES.add(forwarder);
        forwarder.register(SessionClass.FORWARDER);
        forwarder.awaitAtLeast(forwarder.registered, 1, "the FORWARDER RegisterSession accepted");
        final FundingClient bridge = new FundingClient(clusterDriverDir, SessionClass.BRIDGE, 3, BRIDGE_SECRET);
        SERVICES.add(bridge);
        bridge.register(SessionClass.BRIDGE);
        bridge.awaitAtLeast(bridge.registered, 1, "the BRIDGE RegisterSession accepted");
        bridge.bindMe();
        bridge.awaitAtLeast(bridge.boundReports, 1, "a feed report naming the bound epoch");
        services = new Thread(() -> { // from here on the only thread that touches the two
            while (!servicesStop) {
                SERVICES.forEach(FundingClient::keepAlive);
                java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100));
            }
        }, "forwarder-and-bridge");
        services.setDaemon(true);
        services.start();
        try (FundingClient admin = new FundingClient(clusterDriverDir, SessionClass.ADMIN, 1, ADMIN_SECRET)) {
            admin.gateOpen();
            admin.awaitAtLeast(admin.gateAccepted, 1, "the global gate OPEN accepted");
        }
        try (FundingClient gateway = new FundingClient(clusterDriverDir, SessionClass.GATEWAY, 4, GATEWAY_SECRET)) {
            gateway.register(SessionClass.GATEWAY);
            gateway.awaitAtLeast(gateway.registered, 1, "the GATEWAY RegisterSession accepted");
            gateway.restingBuy(USER_B, FixedPoint.fromDouble(40000.0), FixedPoint.fromDouble(0.01));
            gateway.awaitAtLeast(gateway.orderAcks, 1, "the create acked");
        }
    }

    @AfterClass
    public static void stopCluster() throws InterruptedException {
        servicesStop = true;
        if (services != null) {
            services.join(10_000);
        }
        CloseHelper.quietCloseAll(SERVICES);
        CloseHelper.quietCloseAll(coreContainer, coreDriver);
        IoUtil.delete(tmp, true);
    }

    private static BridgeConfig dumpConfig() {
        return new BridgeConfig(List.of("localhost"), CORE_PORT_BASE, "localhost:0", "localhost");
    }

    private static String dump(final CoreDumpDriver driver, final Function<MediaDriver.Context, MediaDriver> launcher) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int exit = CoreDump.run(driver, dumpConfig(), TOOL_ENV::get, launcher, new PrintStream(out, true, StandardCharsets.UTF_8));
        assertEquals("CoreDump exit code", 0, exit);
        return out.toString(StandardCharsets.UTF_8).trim();
    }

    /** The embedded run: the real launcher, recording the directory it was given. */
    private static String dumpEmbedded(final AtomicReference<String> launchedDir) {
        return dump(CoreDumpDriver.parse("embedded", null), ctx -> {
            launchedDir.set(ctx.aeronDirectoryName());
            return MediaDriver.launch(ctx);
        });
    }

    /** The external run: no tmpfs for the tool, so any launch fails the test. */
    private static String dumpExternal(final UnaryOperator<CoreDumpDriver> build) {
        return dump(build.apply(CoreDumpDriver.parse("external", clusterDriverDir)), ctx -> {
            throw new AssertionError(EMBEDDED_IN_EXTERNAL);
        });
    }

    @Test
    public void embeddedAndExternalPrintTheSameSnapshot() {
        final AtomicReference<String> launchedDir = new AtomicReference<>();
        final String embedded = dumpEmbedded(launchedDir);

        assertNotNull("embedded mode launches its own driver", launchedDir.get());
        assertTrue(launchedDir.get(), launchedDir.get().startsWith("/dev/shm/aeron-aedump-"));
        assertFalse("embedded run leaves no directory in /dev/shm: " + launchedDir.get(),
                new File(launchedDir.get()).exists());

        final boolean ignoreSwitch = Boolean.getBoolean("coredump.test.ignoreSwitch");
        final String external = dumpExternal(ignoreSwitch ? SWITCH_IGNORED : REAL_BUILD);

        assertTrue(embedded, embedded.contains("{\"userId\":" + USER_A + ",\"assetId\":" + Asset.BTC.id()));
        assertTrue(embedded, embedded.contains("{\"userId\":" + USER_B + ",\"assetId\":" + Asset.USD.id()));
        assertTrue("USER_B's order holds 400 USD: " + embedded, embedded.contains("{\"orderId\":1,\"userId\":" + USER_B
                + ",\"assetId\":" + Asset.USD.id() + ",\"remaining\":" + FixedPoint.fromDouble(400.0) + "}"));
        assertTrue(embedded, embedded.contains("\"asOfLogPosition\":"));
        assertEquals("the same snapshot in both driver modes", withoutPosition(embedded), withoutPosition(external));
    }

    /** The log goes on between the two dumps (sessions, sweeps); the position of the last change of the ledger stays in. */
    private static String withoutPosition(final String dump) {
        return dump.replaceAll("\"asOfLogPosition\":\\d+", "\"asOfLogPosition\":0");
    }

    /** A key the core refuses ends the dump with the core's reason at once, not at the 30 s deadline. */
    @Test(timeout = 25_000)
    public void aRefusedKeyEndsTheDumpAtOnceWithTheReason() {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        final PrintStream stderr = System.err;
        final int exit;
        System.setErr(new PrintStream(err, true, StandardCharsets.UTF_8));
        try {
            exit = CoreDump.run(CoreDumpDriver.parse("external", clusterDriverDir), dumpConfig(),
                    java.util.Map.of("CORE_AUTH_CREDENTIAL", "6:TOOL:" + LIMITED_TOOL_SECRET)::get, ctx -> {
                        throw new AssertionError(EMBEDDED_IN_EXTERNAL);
                    }, new PrintStream(out, true, StandardCharsets.UTF_8));
        } finally {
            System.setErr(stderr);
        }
        final String text = err.toString(StandardCharsets.UTF_8);
        assertEquals(text, 4, exit);
        assertTrue(text, text.contains("CoreDump: the core refused the ledger page: reason NOT_OWNER"));
        assertEquals("nothing on stdout", "", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    public void externalCheckCatchesAnIgnoredSwitch() {
        final AssertionError e = assertThrows(AssertionError.class, () -> dumpExternal(SWITCH_IGNORED));
        assertEquals(EMBEDDED_IN_EXTERNAL, e.getMessage());
    }

    private static String marketCommand(final boolean halt, final String market, final int expectedExit) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final int exit = CoreMarketHalt.run(CoreMarketHalt.parse(halt, new String[] {market}),
                CoreDumpDriver.parse("external", clusterDriverDir), dumpConfig(),
                java.util.Map.of("CORE_AUTH_CREDENTIAL", "1:ADMIN:" + ADMIN_SECRET)::get,
                new PrintStream(out, true, StandardCharsets.UTF_8));
        final String text = out.toString(StandardCharsets.UTF_8);
        assertEquals(text, expectedExit, exit);
        return text;
    }

    private static void assertSays(final String text, final String... parts) {
        for (final String part : parts) {
            assertTrue("expected '" + part + "' in: " + text, text.contains(part));
        }
    }

    /** market-halt and market-reopen against the real core, over the external driver: each state read back from it. */
    @Test
    public void aMarketIsHaltedAndReopenedAndReadBackFromTheCore() {
        assertSays(marketCommand(false, "1", 0), "result=DUPLICATE", "market 1 was already open");
        assertSays(marketCommand(true, "1", 0), "result=ACCEPTED", "circuitBreaker=TRIPPED", "done: market 1 is halted");
        assertSays(marketCommand(true, "1", 0), "result=DUPLICATE", "circuitBreaker=TRIPPED", "market 1 was already halted");
        assertSays(marketCommand(false, "2", 0), "market 2 was already open");
        try (FundingClient admin = new FundingClient(clusterDriverDir, SessionClass.ADMIN, 1, ADMIN_SECRET)) {
            admin.gate(1, GateState.SUSPENDED);
            admin.awaitAtLeast(admin.gateAccepted, 1, "the gate of market 1 closed");
            assertSays(marketCommand(false, "1", 0), "result=ACCEPTED", "circuitBreaker=RESET", "done: market 1 is open",
                    "gate: market=SUSPENDED reasons={admin} global=OPEN", "still takes NO orders");
            admin.gate(1, GateState.OPEN);
            admin.awaitAtLeast(admin.gateAccepted, 2, "the gate of market 1 opened");
        }
        assertSays(marketCommand(false, "1", 0), "gate: market=OPEN reasons={} global=OPEN reasons={}");
        final String unknown = marketCommand(true, "999", 4);
        assertSays(unknown, "result=REJECTED reason=UNKNOWN_MARKET");
        assertFalse(unknown, unknown.contains("done"));
    }

    /**
     * Funds the ledger through the cluster's own driver with the TOOL key, as the bridge end-to-end test does; with the
     * ADMIN key it sends the genesis CoreConfig first.
     */
    private static final class FundingClient implements AutoCloseable {
        final AtomicInteger balanceUpdates = new AtomicInteger();
        final AtomicInteger adopted = new AtomicInteger();
        final AtomicInteger limitsAccepted = new AtomicInteger();
        final AtomicInteger registered = new AtomicInteger();
        final AtomicInteger gateAccepted = new AtomicInteger();
        final AtomicInteger boundReports = new AtomicInteger();
        final AtomicInteger orderAcks = new AtomicInteger();
        private final FeedPositionReportDecoder feedReport = new FeedPositionReportDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final AeronCluster cluster;
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final BalanceUpdateBatchDecoder balanceBatch = new BalanceUpdateBatchDecoder();
        private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
        private final DepositEncoder depositEnc = new DepositEncoder();
        private final UnsafeBuffer buf = new UnsafeBuffer(new byte[4096]);

        FundingClient(final String aeronDir, final SessionClass cls, final int keyId, final String secret) {
            cluster = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(new com.openexchange.core.auth.CoreCredentials(cls, keyId,
                            HexFormat.of().parseHex(secret)).sessionSupplier())
                    .aeronDirectoryName(aeronDir)
                    .ingressChannel("aeron:udp?term-length=4m|mtu=8192")
                    .ingressEndpoints("0=localhost:" + (CORE_PORT_BASE + 2))
                    .egressChannel("aeron:udp?endpoint=localhost:0|term-length=4m")
                    .egressListener(this::onMessage));
        }

        private void onMessage(final long sessionId, final long timestamp, final DirectBuffer buffer,
                               final int offset, final int length, final Header h) {
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case BalanceUpdateDecoder.TEMPLATE_ID:
                    balanceUpdates.incrementAndGet();
                    break;
                case BalanceUpdateBatchDecoder.TEMPLATE_ID:
                    balanceBatch.wrapAndApplyHeader(buffer, offset, header);
                    balanceUpdates.addAndGet(balanceBatch.updates().count());
                    break;
                case AdminAckDecoder.TEMPLATE_ID:
                    adminAck.wrapAndApplyHeader(buffer, offset, header);
                    if (adminAck.refTemplateId() == CoreConfigEncoder.TEMPLATE_ID && adminAck.result() == AdminResult.ADOPTED) {
                        adopted.incrementAndGet();
                    }
                    if (adminAck.refTemplateId() == CoreLimitsSetEncoder.TEMPLATE_ID && adminAck.result() == AdminResult.ACCEPTED) {
                        limitsAccepted.incrementAndGet();
                    }
                    if (adminAck.refTemplateId() == RegisterSessionEncoder.TEMPLATE_ID && adminAck.result() != AdminResult.REJECTED) {
                        registered.incrementAndGet();
                    }
                    if (adminAck.refTemplateId() == OrderEntryGateEncoder.TEMPLATE_ID && adminAck.result() == AdminResult.ACCEPTED) {
                        gateAccepted.incrementAndGet();
                    }
                    break;
                case FeedPositionReportDecoder.TEMPLATE_ID:
                    feedReport.wrapAndApplyHeader(buffer, offset, header);
                    if (feedReport.meEpoch() == GENESIS_ID) {
                        boundReports.incrementAndGet();
                    }
                    break;
                case OrderAckDecoder.TEMPLATE_ID:
                    orderAcks.incrementAndGet();
                    break;
                default:
                    break;
            }
        }

        /** The genesis CoreConfig: the compiled market and asset tables, configVersion 1 at behaviour 5. */
        void genesis() {
            final CoreConfigEncoder e = new CoreConfigEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0x70).configVersion(1).behaviorVersion(5).genesisId(GENESIS_ID)
                    .maxWireVersion(MessageHeaderEncoder.SCHEMA_VERSION);
            final CoreConfigEncoder.MarketsEncoder m = e.marketsCount(Market.ALL.length);
            for (final Market d : Market.ALL) {
                m.next().marketId(d.marketId()).symbol(d.symbol()).baseAssetId(d.baseAsset().id())
                        .quoteAssetId(d.quoteAsset().id()).tickSize(500_000L).minPrice(500_000L).maxPrice(1_000_000_000_000_000L).lotSize(1);
            }
            final CoreConfigEncoder.AssetsEncoder a = e.assetsCount(Asset.values().length);
            for (final Asset d : Asset.values()) {
                a.next().assetId(d.id()).code(d.name()).scale((short) 8);
            }
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        /** ADMIN: the limits record. */
        void limits() {
            final CoreLimitsSetEncoder e = new CoreLimitsSetEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0x77).configVersion(1).orderRequestTtlMs(60_000).moneyRequestTtlMs(900_000)
                    .orderEventRingCapacity(1_024).maxRememberedRequests(1_000).maxUsers(100).maxOpenOrders(100);
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        /** RegisterSession as {@code cls}: acks and control, and the balance stream for the TOOL that funds. */
        void register(final SessionClass cls) {
            final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0x80).sessionClass(cls).readerKind((short) 0)
                    .resumable(com.openexchange.core.infrastructure.generated.BoolFlag.TRUE).identity(0).sourceEpoch(0);
            final EgressChannelsEncoder ch = e.channels().clear();
            ch.acks(true).control(true).balances(cls == SessionClass.TOOL);
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        /** The ME's FRESH engine config at journalSeq 1 binding GENESIS_ID, then a feed position query behind it. */
        void bindMe() {
            final MeEngineConfigEncoder e = new MeEngineConfigEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .egressSeq(1).journalSeq(1).meEpoch(GENESIS_ID).configVersion(1).behaviorVersion(2)
                    .ledgerCapacity(Integer.MAX_VALUE).maxWireVersion(12).decision(ConfigDecision.FRESH);
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
            final QueryFeedPositionEncoder q = new QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0x51);
            offer(MessageHeaderEncoder.ENCODED_LENGTH + q.encodedLength());
        }

        /** ADMIN: the global gate OPEN. */
        void gateOpen() {
            gate(0, GateState.OPEN);
        }

        void gate(final int marketId, final GateState state) {
            final OrderEntryGateEncoder e = new OrderEntryGateEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0x73).marketId(marketId).state(state).reason(GateReason.ADMIN);
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        /** GATEWAY: a GTC LIMIT BUY on BTC-USD that rests (no ME runs here). */
        void restingBuy(final long userId, final long price, final long qty) {
            final CreateOrderEncoder e = new CreateOrderEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0x50).userId(userId).clientOrderIdHigh(0).clientOrderIdLow(1).requestIdHigh(0x5EL)
                    .requestIdLow(1).marketId(Market.BTC_USD.marketId()).side(Side.BUY).orderType(OrderType.LIMIT)
                    .timeInForce(TimeInForce.GTC).price(price).quantity(qty).budget(0).stopPrice(0).trailingDelta(0)
                    .displayQty(0).expiresAtUs(0);
            e.flags().clear();
            offer(MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength());
        }

        void deposit(final long userId, final int assetId, final long amount) {
            depositEnc.wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(0).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0).requestIdLow(0);
            offer(MessageHeaderEncoder.ENCODED_LENGTH + depositEnc.encodedLength());
        }

        private void offer(final int length) {
            final long deadline = System.currentTimeMillis() + 10_000;
            while (cluster.offer(buf, 0, length) < 0) {
                assertTrue("funding offer timed out", System.currentTimeMillis() < deadline);
                cluster.pollEgress();
                cluster.sendKeepAlive();
                Thread.onSpinWait();
            }
        }

        void keepAlive() {
            cluster.pollEgress();
            cluster.sendKeepAlive();
        }

        void awaitAtLeast(final AtomicInteger counter, final int expected, final String what) {
            final long deadline = System.currentTimeMillis() + 15_000;
            while (counter.get() < expected) {
                assertTrue("timed out waiting for " + what + ", have " + counter.get(),
                        System.currentTimeMillis() < deadline);
                keepAlive();
                try {
                    Thread.sleep(5);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        }

        @Override
        public void close() {
            CloseHelper.quietClose(cluster);
        }
    }
}
