// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.application.engine.feed.FeedState;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.ConfigDecision;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.GateReason;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateEncoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.RecordingLog;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.security.CredentialsSupplier;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * On a real single-member cluster: behaviour 5 (the genesis ADOPT and two ACCEPTs at the same behaviour), the ME epoch
 * bound by the FRESH
 * record from a registered BRIDGE, a GAP latch, a service snapshot, a cold restart on the same dirs: the restored node
 * reports the same FeedPositionReport, the missing entries then apply and reach-clear the latch, and ADMIN OPEN passes.
 *
 * <p>Along the way {@code core_snapshot_feed_cursor}: -1 before any snapshot, the cursor the image holds once taken and
 * after the restore from it, unchanged while later entries apply, and the new cursor at the next snapshot and after a
 * second cold restart from that one.</p>
 */
public class FeedStateRestoreClusterTest {

    private static final int PORT_BASE = 21000;
    private static final long TIMEOUT_MS = 20_000;
    private static final int SNAPSHOT_LOG_BYTES = 32 * 1024;
    private static final long GENESIS = 0x5EEDL;
    private static final long ONE = FixedPoint.fromDouble(1.0);

    private static final class Capture implements EgressListener {
        final List<String> frames = new CopyOnWriteArrayList<>();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final AdminAckDecoder ack = new AdminAckDecoder();
        private final FeedPositionReportDecoder report = new FeedPositionReportDecoder();

        public void onMessage(final long sessionId, final long timestamp, final DirectBuffer buffer, final int offset,
                              final int length, final io.aeron.logbuffer.Header h) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case AdminAckDecoder.TEMPLATE_ID:
                    ack.wrapAndApplyHeader(buffer, offset, header);
                    frames.add("ADMINACK ref=" + ack.refTemplateId() + " corr=" + ack.correlationId() + " result=" + ack.result()
                            + " reason=" + ack.reason());
                    break;
                case FeedPositionReportDecoder.TEMPLATE_ID:
                    report.wrapAndApplyHeader(buffer, offset, header);
                    frames.add("FEEDPOS corr=" + report.correlationId() + " epoch=" + report.meEpoch() + " jseq="
                            + report.lastAppliedJournalSeq() + " halted=" + report.feedHalted() + " reason=" + report.haltReason()
                            + " consumePos=" + report.consumePosition());
                    break;
                default:
                    break;
            }
        }

        String await(final AeronCluster client, final Predicate<String> match, final String why) {
            final long deadline = System.currentTimeMillis() + TIMEOUT_MS;
            final BackoffIdleStrategy idle = new BackoffIdleStrategy();
            long keepAlive = System.currentTimeMillis();
            while (System.currentTimeMillis() < deadline) {
                for (final String f : frames) {
                    if (match.test(f)) {
                        return f;
                    }
                }
                client.pollEgress();
                if (System.currentTimeMillis() - keepAlive >= 1_000) {
                    client.sendKeepAlive();
                    keepAlive = System.currentTimeMillis();
                }
                idle.idle();
            }
            fail(why + "; frames seen: " + frames);
            return null;
        }
    }

    private static final class Node {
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

    private final UnsafeBuffer ingress = new UnsafeBuffer(new byte[4096]);
    private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();

    private int coreConfig(final long corr, final long version) {
        return CoreRestoreRig.Encoders.coreConfig(ingress, corr, version, GENESIS);
    }

    private int engineConfig(final long js, final long cfg, final ConfigDecision decision) {
        final MeEngineConfigEncoder e = new MeEngineConfigEncoder().wrapAndApplyHeader(ingress, 0, headerEnc)
                .egressSeq(100 + js).journalSeq(js).meEpoch(GENESIS).configVersion(cfg).behaviorVersion(2).ledgerCapacity(CoreRestoreRig.ME_CAPACITY)
                .maxWireVersion(12).decision(decision);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private int query(final long corr) {
        final QueryFeedPositionEncoder e = new QueryFeedPositionEncoder().wrapAndApplyHeader(ingress, 0, headerEnc).correlationId(corr);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private int gateOpen(final long corr) {
        final OrderEntryGateEncoder e = new OrderEntryGateEncoder().wrapAndApplyHeader(ingress, 0, headerEnc)
                .correlationId(corr).marketId(0).state(GateState.OPEN).reason(GateReason.ADMIN);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private int deposit(final long userId) {
        final DepositEncoder e = new DepositEncoder().wrapAndApplyHeader(ingress, 0, headerEnc)
                .correlationId(0).userId(userId).assetId(Asset.USD.id()).amount(ONE).requestIdHigh(0).requestIdLow(0);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private void offer(final AeronCluster client, final int length) {
        final long deadline = System.currentTimeMillis() + TIMEOUT_MS;
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() < deadline) {
            if (client.offer(ingress, 0, length) > 0) {
                return;
            }
            client.pollEgress();
            idle.idle();
        }
        throw new IllegalStateException("offer not accepted within timeout");
    }

    private static AeronCluster connect(final String aeronDir, final List<String> hosts, final CredentialsSupplier credentials,
                                        final Capture capture) throws InterruptedException {
        final long deadline = System.currentTimeMillis() + 60_000;
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                return AeronCluster.connect(new AeronCluster.Context()
                        .credentialsSupplier(credentials)
                        .egressListener(capture)
                        .egressChannel("aeron:udp?endpoint=localhost:0")
                        .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                        .aeronDirectoryName(aeronDir)
                        .ingressEndpoints(ClusterConfig.ingressEndpoints(hosts, PORT_BASE, ClusterConfig.CLIENT_FACING_PORT_OFFSET))
                        .messageTimeoutNs(TimeUnit.SECONDS.toNanos(5)));
            } catch (final RuntimeException e) {
                last = e;
                Thread.sleep(250);
            }
        }
        throw new IllegalStateException("could not connect to the node", last);
    }

    private static Node boot(final List<String> hosts, final File baseDir, final String aeronDir) {
        final CoreClusteredService service = new CoreClusteredService();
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

    private static boolean hasValidServiceSnapshot(final File clusterDir) {
        return newestServiceSnapshotPosition(clusterDir, -1L) >= 0;
    }

    /** The log position of the newest valid service snapshot above {@code after}, or -1. */
    private static long newestServiceSnapshotPosition(final File clusterDir, final long after) {
        long newest = -1L;
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            for (final RecordingLog.Entry entry : recordingLog.entries()) {
                if (entry.type == RecordingLog.ENTRY_TYPE_SNAPSHOT && entry.isValid && entry.serviceId == 0
                        && entry.logPosition > after && entry.logPosition > newest) {
                    newest = entry.logPosition;
                }
            }
        }
        return newest;
    }

    /** Deposits until a valid service snapshot above {@code after} exists; returns its log position. */
    private long snapshotAbove(final AeronCluster tool, final File clusterDir, final long after) throws InterruptedException {
        final long deadline = System.currentTimeMillis() + 30_000;
        long position;
        while ((position = newestServiceSnapshotPosition(clusterDir, after)) < 0) {
            if (System.currentTimeMillis() > deadline) {
                fail("no valid service snapshot above " + after + " within 30 s");
            }
            for (int i = 0; i < 128; i++) {
                offer(tool, deposit(9));
            }
            Thread.sleep(200);
        }
        return position;
    }

    /**
     * {@code core_snapshot_feed_cursor}, {@code core_snapshot_feed_epoch} and {@code core_snapshot_last_log_position}
     * from one scrape.
     */
    private static String[] snapshotCursor(final Node node) {
        final String body = ServiceProbe.nodeMetricsText(node.service);
        return new String[] {ServiceProbe.seriesValue(body, "core_snapshot_feed_cursor"),
                ServiceProbe.seriesValue(body, "core_snapshot_feed_epoch"),
                ServiceProbe.seriesValue(body, "core_snapshot_last_log_position")};
    }

    /** The expected {@link #snapshotCursor} triple: cursor, the bound genesis epoch, the snapshot's position. */
    private static List<String> taken(final long cursor, final long position) {
        return List.of(Long.toString(cursor), Long.toString(GENESIS), Long.toString(position));
    }

    private static void register(final AeronCluster client, final SessionClass cls) {
        TestAuth.register(client, cls);
    }

    @Test
    public void bindGapSnapshotColdRestartReportEqualThenHealAndOpen() throws Exception {
        System.setProperty("snapshot.log.bytes", Integer.toString(SNAPSHOT_LOG_BYTES));
        System.setProperty("snapshot.interval.minutes", "0");
        final File tmp = new File(System.getProperty("java.io.tmpdir"), "core-feedstate-restore-" + PORT_BASE);
        IoUtil.delete(tmp, true);
        final String aeronDir = new File(tmp, "driver").getAbsolutePath();
        final File baseDir = new File(tmp, "node0");
        final List<String> hosts = List.of("localhost");
        Node node = null;
        AeronCluster admin = null, bridge = null, tool = null, admin2 = null, bridge2 = null, forwarder = null;
        try {
            node = boot(hosts, baseDir, aeronDir);
            final Capture adminCap = new Capture();
            admin = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.ADMIN), adminCap);
            for (long v = 1; v <= 3; v++) {
                offer(admin, coreConfig(0x70L + v, v));
                final long corr = 0x70L + v;
                final String ack = adminCap.await(admin, f -> f.startsWith("ADMINACK ref=70 corr=" + corr),
                        "CoreConfig " + v + " must be acked");
                assertTrue(ack, ack.contains(v == 1 ? "result=ADOPTED" : "result=ACCEPTED"));
            }
            final Capture bridgeCap = new Capture();
            bridge = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.BRIDGE), bridgeCap);
            register(bridge, SessionClass.BRIDGE);
            bridgeCap.await(bridge, f -> f.startsWith("ADMINACK ref=80"), "the BRIDGE RegisterSession must be acked");
            // bind on the FRESH record, then a gap: journalSeq 5 while the cursor is 1
            offer(bridge, engineConfig(1, 1, ConfigDecision.FRESH));
            offer(bridge, engineConfig(5, 5, ConfigDecision.BUMP));
            offer(bridge, query(0xFE1L));
            final String before = bridgeCap.await(bridge, f -> f.startsWith("FEEDPOS corr=" + 0xFE1L), "the feed report");
            assertTrue(before, before.contains("epoch=" + GENESIS) && before.contains("jseq=1") && before.contains("halted=TRUE")
                    && before.contains("reason=GAP"));
            final File clusterDir = node.cfg.consensusModuleContext().clusterDir();
            assertTrue("no snapshot yet", !hasValidServiceSnapshot(clusterDir));
            assertEquals("before any snapshot the snapshot feed cursor and epoch read -1", List.of("-1", "-1", "-1"),
                    List.of(snapshotCursor(node)));

            // a service snapshot that holds the latch, then a cold restart on the same dirs
            final Capture toolCap = new Capture();
            tool = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.TOOL), toolCap);
            final long firstSnapshot = snapshotAbove(tool, clusterDir, -1L);
            assertEquals("the taken snapshot holds cursor 1, paired with its own position",
                    taken(1, firstSnapshot), List.of(snapshotCursor(node)));
            CloseHelper.quietCloseAll(tool, bridge, admin);
            tool = null; bridge = null; admin = null;
            node.close();
            node = boot(hosts, baseDir, aeronDir);

            final Capture bridgeCap2 = new Capture();
            bridge2 = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.BRIDGE), bridgeCap2);
            register(bridge2, SessionClass.BRIDGE);
            bridgeCap2.await(bridge2, f -> f.startsWith("ADMINACK ref=80"), "the restarted node acks the bridge");
            offer(bridge2, query(0xFE2L));
            final String after = bridgeCap2.await(bridge2, f -> f.startsWith("FEEDPOS corr=" + 0xFE2L), "the restored report");
            assertEquals("the restored node reports the same FeedPositionReport", before.replace("corr=" + 0xFE1L, ""),
                    after.replace("corr=" + 0xFE2L, ""));
            final FeedState restored = node.service.engine().feed();
            assertEquals(GENESIS, restored.boundMeEpoch());
            assertEquals(1L, restored.lastAppliedJournalSeq());
            assertEquals(com.openexchange.core.domain.FeedHaltReason.GAP, restored.haltReason()); // The GAP record
            assertEquals("the GAP record survived the cold restart (section 12)", 1, restored.laneHaltCount());
            assertEquals("the restored node reports the cursor of the image it loaded",
                    taken(1, firstSnapshot), List.of(snapshotCursor(node)));

            // the missing entries are delivered: the GAP reach-clears, the held entry then applies
            offer(bridge2, engineConfig(2, 2, ConfigDecision.BUMP));
            offer(bridge2, engineConfig(3, 3, ConfigDecision.BUMP));
            offer(bridge2, engineConfig(4, 4, ConfigDecision.BUMP));
            offer(bridge2, engineConfig(5, 5, ConfigDecision.BUMP));
            offer(bridge2, query(0xFE3L));
            final String healed = bridgeCap2.await(bridge2, f -> f.startsWith("FEEDPOS corr=" + 0xFE3L), "the healed report");
            assertTrue(healed, healed.contains("jseq=5") && healed.contains("halted=FALSE") && healed.contains("reason=NONE"));
            assertEquals("entries applied after the snapshot do not move its feed cursor",
                    taken(1, firstSnapshot), List.of(snapshotCursor(node)));

            // the member came from its own disk: the operator passes its start check before the exchange opens
            CoreRestoreRig.passStartCheck(aeronDir, ClusterConfig.ingressEndpoints(hosts, PORT_BASE,
                    ClusterConfig.CLIENT_FACING_PORT_OFFSET));
            final Capture adminCap2 = new Capture();
            admin2 = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.ADMIN), adminCap2);
            // a bridge alone matches nothing: the gate opens only with a forwarder beside it
            final Capture fwdCap = new Capture();
            forwarder = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.FORWARDER), fwdCap);
            register(forwarder, SessionClass.FORWARDER);
            fwdCap.await(forwarder, f -> f.startsWith("ADMINACK ref=80"), "the FORWARDER RegisterSession must be acked");
            offer(admin2, CoreRestoreRig.limits(ingress, 0x77L));
            offer(admin2, gateOpen(0xAD9L));
            final String open = adminCap2.await(admin2, f -> f.startsWith("ADMINACK ref=73"), "ADMIN OPEN must be acked");
            assertTrue("ADMIN OPEN passes once the epoch is bound and the latch is gone: " + open, open.contains("result=ACCEPTED"));

            // the next snapshot holds the healed cursor, and a second cold restart restores it from that image
            tool = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.TOOL), new Capture());
            final long secondSnapshot = snapshotAbove(tool, clusterDir, firstSnapshot);
            assertEquals("the next snapshot holds cursor 5", taken(5, secondSnapshot), List.of(snapshotCursor(node)));
            // ME entries after the snapshot move the live cursor to 7; the snapshot's cursor stays 5
            offer(bridge2, engineConfig(6, 6, ConfigDecision.BUMP));
            offer(bridge2, engineConfig(7, 7, ConfigDecision.BUMP));
            offer(bridge2, query(0xFE4L));
            final String moved = bridgeCap2.await(bridge2, f -> f.startsWith("FEEDPOS corr=" + 0xFE4L), "the moved report");
            assertTrue(moved, moved.contains("jseq=7") && moved.contains("halted=FALSE"));
            assertEquals("entries applied after the snapshot do not move its feed cursor", taken(5, secondSnapshot),
                    List.of(snapshotCursor(node)));
            CloseHelper.quietCloseAll(admin2, bridge2, tool, forwarder);
            forwarder = null; admin2 = null; bridge2 = null; tool = null;
            node.close();
            node = boot(hosts, baseDir, aeronDir);
            final Capture bridgeCap3 = new Capture();
            bridge2 = connect(aeronDir, hosts, TestAuth.credentials(SessionClass.BRIDGE), bridgeCap3);
            register(bridge2, SessionClass.BRIDGE);
            bridgeCap3.await(bridge2, f -> f.startsWith("ADMINACK ref=80"), "the twice restarted node acks the bridge");
            assertEquals("the replayed log moved the live cursor past the image", 7L,
                    node.service.engine().feed().lastAppliedJournalSeq());
            assertEquals("the second restart restores the cursor of the second image, not the replayed one",
                    taken(5, secondSnapshot), List.of(snapshotCursor(node)));
        } finally {
            CloseHelper.quietCloseAll(forwarder, admin2, bridge2, tool, bridge, admin);
            if (node != null) {
                node.close();
            }
            IoUtil.delete(tmp, true);
            System.clearProperty("snapshot.log.bytes");
            System.clearProperty("snapshot.interval.minutes");
        }
    }
}
