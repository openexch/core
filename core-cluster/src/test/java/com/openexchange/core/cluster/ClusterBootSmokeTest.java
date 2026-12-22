// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.generated.BalanceUpdateBatchDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.WithdrawAckDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawEncoder;
import io.aeron.cluster.ClusteredMediaDriver;
import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Boots a real single-node, embedded-driver, <b>backoff-idle</b> core cluster in-process on
 * isolated ports/dirs, connects an Aeron cluster client, submits DEPOSIT + WITHDRAW as SBE ingress over the
 * wire, and verifies the SBE egress. This is the first proof that the whole node actually runs — the
 * {@code CoreClusteredService} → demuxer → engine → publisher path works end-to-end through real
 * consensus + archive, not just in-process against a plain engine.
 *
 * <p>Backoff idle (not busy-spin) keeps the footprint low enough to co-reside with the live stack.
 * Everything is torn down and the temp dirs deleted in a finally block.</p>
 */
public class ClusterBootSmokeTest {

    private static final int PORT_BASE = 19300; // disjoint from ME (9000-9299) and reserved core (9300)
    private static final long USER = 4242L;
    private static final long WITHDRAW_CORR = 0xC0FFEEL; // client correlationId echoed on the WithdrawAck

    /** Captures decoded egress messages on the client's poll thread. */
    private static final class CapturingEgress implements EgressListener {
        final AtomicInteger withdrawAcks = new AtomicInteger();
        final AtomicLong lastWithdrawAckCorr = new AtomicLong(-1);
        final AtomicLong lastLocked = new AtomicLong(-1);
        final AtomicLong lastAvail = new AtomicLong(-1);
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final WithdrawAckDecoder withdrawAck = new WithdrawAckDecoder();
        private final BalanceUpdateDecoder balance = new BalanceUpdateDecoder();
        private final BalanceUpdateBatchDecoder balanceBatch = new BalanceUpdateBatchDecoder();

        @Override
        public void onMessage(long clusterSessionId, long timestamp, DirectBuffer buffer,
                              int offset, int length, Header aeronHeader) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case WithdrawAckDecoder.TEMPLATE_ID:
                    withdrawAck.wrapAndApplyHeader(buffer, offset, header);
                    lastWithdrawAckCorr.set(withdrawAck.correlationId());
                    withdrawAcks.incrementAndGet();
                    break;
                case BalanceUpdateDecoder.TEMPLATE_ID:
                    balance.wrapAndApplyHeader(buffer, offset, header);
                    lastAvail.set(balance.available());
                    lastLocked.set(balance.locked());
                    break;
                case BalanceUpdateBatchDecoder.TEMPLATE_ID:
                    // v5: live egress coalesces BalanceUpdates into batch frames (a lone update is a batch of 1).
                    balanceBatch.wrapAndApplyHeader(buffer, offset, header);
                    for (final BalanceUpdateBatchDecoder.UpdatesDecoder u : balanceBatch.updates()) {
                        lastAvail.set(u.available());
                        lastLocked.set(u.locked());
                    }
                    break;
                default:
                    break;
            }
        }
    }

    @Test
    public void bootsAcceptsIngressAndEmitsEgress() throws Exception {
        boot(null);
    }

    @Test
    public void sharedDriverAndArchiveAcceptIngressAndEmitEgress() throws Exception {
        boot("shared");
    }

    private void boot(final String threading) throws Exception {
        final File tmp = new File(System.getProperty("java.io.tmpdir"),
                "core-boot-smoke-" + PORT_BASE);
        IoUtil.delete(tmp, true);
        final String aeronDir = new File(tmp, "driver").getAbsolutePath();
        final File baseDir = new File(tmp, "node0");

        final List<String> hosts = List.of("localhost");
        final CoreClusteredService service = new CoreClusteredService();
        final var env = TestAuth.memberEnv();
        final ClusterConfig cfg = ClusterConfig.create(
                name -> "TRANSPORT_DRIVER_THREADING".equals(name) ? threading : env.apply(name),
                0, hosts, PORT_BASE, baseDir, service);
        final String expected = threading == null ? "DEDICATED" : "SHARED";
        assertEquals(expected, cfg.mediaDriverContext().threadingMode().name());
        assertEquals(expected, cfg.archiveContext().threadingMode().name());
        cfg.memberCompat(cfg.memberCompat(), com.openexchange.cluster.MemberCompat.testRefusal("rig"));
        cfg.aeronDirectoryName(aeronDir);
        cfg.idleStrategySupplier(BackoffIdleStrategy::new); // never busy-spin
        cfg.errorHandler(Throwable::printStackTrace);
        cfg.consensusModuleContext()
                .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .electionTimeoutNs(TimeUnit.SECONDS.toNanos(1))
                .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                .terminationTimeoutNs(TimeUnit.SECONDS.toNanos(2));

        ClusteredMediaDriver mediaDriver = null;
        ClusteredServiceContainer container = null;
        AeronCluster client = null;
        final CapturingEgress egress = new CapturingEgress();
        try {
            mediaDriver = ClusteredMediaDriver.launch(
                    cfg.mediaDriverContext().dirDeleteOnStart(true).dirDeleteOnShutdown(true)
                            .mtuLength(8192),
                    cfg.archiveContext(),
                    cfg.consensusModuleContext());
            container = ClusteredServiceContainer.launch(cfg.clusteredServiceContext());
            // the behaviour-4 genesis: nothing moves money before it
            CoreRestoreRig.adoptOnce(aeronDir, ClusterConfig.ingressEndpoints(hosts, PORT_BASE,
                    ClusterConfig.CLIENT_FACING_PORT_OFFSET), ShadowClusterRig.GENESIS);

            client = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(TestAuth.credentials(SessionClass.TOOL))
                    .egressListener(egress)
                    .egressChannel("aeron:udp?endpoint=localhost:0")
                    .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                    .aeronDirectoryName(aeronDir)
                    .ingressEndpoints(ClusterConfig.ingressEndpoints(
                            hosts, PORT_BASE, ClusterConfig.CLIENT_FACING_PORT_OFFSET))
                    .messageTimeoutNs(TimeUnit.SECONDS.toNanos(10)));

            // The live BalanceUpdate is a broadcast: a session receives it only once registered for it.
            TestAuth.register(client, SessionClass.TOOL);
            // DEPOSIT 1000 USD, then WITHDRAW 600 USD (carrying a correlationId to echo).
            offer(client, encodeDeposit(USER, Asset.USD.id(), FixedPoint.fromDouble(1000.0)));
            offer(client, encodeWithdraw(WITHDRAW_CORR, USER, Asset.USD.id(), FixedPoint.fromDouble(600.0)));

            // Poll egress until we've seen the WithdrawAck + the post-withdraw BalanceUpdate (available=400), or time out.
            final long expectAvail = FixedPoint.fromDouble(400.0);
            final long deadline = System.currentTimeMillis() + 15_000;
            final BackoffIdleStrategy idle = new BackoffIdleStrategy();
            while (System.currentTimeMillis() < deadline) {
                int work = client.pollEgress();
                if (egress.withdrawAcks.get() >= 1 && egress.lastAvail.get() == expectAvail) {
                    break;
                }
                idle.idle(work);
            }

            assertTrue("expected a WithdrawAck egress", egress.withdrawAcks.get() >= 1);
            assertEquals("WithdrawAck echoes the request correlationId", WITHDRAW_CORR, egress.lastWithdrawAckCorr.get());
            assertEquals("post-withdraw available balance", expectAvail, egress.lastAvail.get());
            assertEquals("post-withdraw locked balance", 0L, egress.lastLocked.get());

            // Egress leaves through a queue drained at the end of each onSessionMessage; the drain backstop is armed
            // only while a queue stays pending, so with a client that keeps up it stays still. The liveness tick is
            // the leader's self-rescheduling chain: prove it fires with NO further ingress. A dead chain here is the
            // match#25 wedge, which stayed invisible until it cost an outage.
            final long livenessBefore = service.livenessTimerFires();
            final long drainsBefore = service.drainTimerFires();
            final long idleDeadline = System.currentTimeMillis() + 5_000;
            while (System.currentTimeMillis() < idleDeadline
                    && service.livenessTimerFires() < livenessBefore + 3) {
                client.pollEgress();
                idle.idle();
            }
            assertTrue("the liveness tick must keep firing without ingress (was " + livenessBefore
                            + ", now " + service.livenessTimerFires() + ")",
                    service.livenessTimerFires() >= livenessBefore + 3);
            assertTrue("the drain backstop stays still with nothing pending (was " + drainsBefore + ", now "
                            + service.drainTimerFires() + ")",
                    service.drainTimerFires() <= drainsBefore + 1);
        } finally {
            CloseHelper.quietClose(client);
            CloseHelper.quietClose(container);
            CloseHelper.quietClose(mediaDriver);
            IoUtil.delete(tmp, true);
        }
    }

    // ---- ingress SBE encoding ----

    private final UnsafeBuffer ingress = new UnsafeBuffer(new byte[256]);
    private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
    private final DepositEncoder depositEnc = new DepositEncoder();
    private final WithdrawEncoder withdrawEnc = new WithdrawEncoder();

    private int encodeDeposit(long userId, int assetId, long amount) {
        depositEnc.wrapAndApplyHeader(ingress, 0, headerEnc)
                .correlationId(0L).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0).requestIdLow(0);
        return MessageHeaderEncoder.ENCODED_LENGTH + depositEnc.encodedLength();
    }

    private int encodeWithdraw(long correlationId, long userId, int assetId, long amount) {
        withdrawEnc.wrapAndApplyHeader(ingress, 0, headerEnc)
                .correlationId(correlationId).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0)
                .requestIdLow(0);
        return MessageHeaderEncoder.ENCODED_LENGTH + withdrawEnc.encodedLength();
    }

    private void offer(AeronCluster client, int length) {
        final long deadline = System.currentTimeMillis() + 10_000;
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() < deadline) {
            long result = client.offer(ingress, 0, length);
            if (result > 0) {
                return;
            }
            client.pollEgress(); // keep the session serviced while backpressured
            idle.idle();
        }
        throw new IllegalStateException("failed to offer ingress within timeout (result kept <= 0)");
    }
}
