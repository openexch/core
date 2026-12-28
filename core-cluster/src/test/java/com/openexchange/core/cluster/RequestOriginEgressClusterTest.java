// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.WithdrawAckDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawEncoder;
import com.openexchange.core.infrastructure.generated.LedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.LedgerPageEndDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateBatchDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.DepositAckDecoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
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
import java.util.function.BooleanSupplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Proves request-origin egress routing end-to-end through a real embedded cluster: request-scoped
 * events (acks, query replies) are delivered ONLY to the session that sent the command, while
 * genuinely shared streams (live BalanceUpdates) still broadcast to every subscribed session. Before
 * this routing existed, every session's queue got a copy of every frame — session count was an egress
 * multiplier — and consumers client-filtered foreign acks.
 *
 * <p>Three clients. A and B subscribe to the four money channels (a session that never asks receives no
 * broadcast); C subscribes to only acks + settlements:</p>
 * <ol>
 *   <li>A's Deposit: the DepositAck reaches A alone; the live BalanceUpdate reaches both.</li>
 *   <li>B's ledger page: rows + end reach B alone; a subsequent deposit's live update still reaches both.</li>
 *   <li>A's Withdraw: the WithdrawAck reaches A alone; the withdrawal's BalanceUpdate reaches both.</li>
 *   <li>C's ledger page: the full reply (rows + end) reaches C even though its
 *       mask holds neither BALANCES nor SNAPSHOTS — replies to a session's own commands bypass the
 *       subscription gate, which narrows BROADCAST alone. Meanwhile no reply frame reaches the
 *       full-subscribed pair, and live BalanceUpdates keep reaching A and B but never C: the mask
 *       still narrows broadcast exactly as asked.</li>
 * </ol>
 *
 * <p>Assertions are decode-level (template + correlation) and batch-aware: since schema v5 the drain
 * coalesces BalanceUpdate runs into batch frames, so a lone update may arrive as a batch of
 * one. Negative assertions ride on per-session egress ORDER: an ack is enqueued before its balance
 * update, so once a session has seen the update, the ack can no longer be in flight for it.</p>
 */
public class RequestOriginEgressClusterTest {

    private static final int PORT_BASE = 19600; // disjoint: boot smoke 19300, cadence 19400, cap 19500
    private static final long USER_A = 7001L;

    /** Batch-aware counts of what one session observed. Values are FixedPoint raw longs. */
    private static final class RecordingEgress implements EgressListener {
        final AtomicInteger depositAcks = new AtomicInteger();
        final AtomicLong lastDepositAckCorrelation = new AtomicLong(-1);
        final AtomicInteger balanceUpdateEntries = new AtomicInteger(); // singles + batch entries
        final AtomicLong lastAvailable = new AtomicLong(-1);
        final AtomicLong lastLocked = new AtomicLong(-1);
        final AtomicInteger pageBalances = new AtomicInteger();
        final AtomicLong lastPageAvailable = new AtomicLong(-1);
        final AtomicInteger pageEnds = new AtomicInteger();
        final AtomicLong lastPageEndCorrelation = new AtomicLong(-1);
        final AtomicInteger lastPageEndBalances = new AtomicInteger(-1);
        final AtomicInteger withdrawAcks = new AtomicInteger();
        final AtomicLong lastWithdrawAckCorrelation = new AtomicLong(-1);

        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final DepositAckDecoder depositAck = new DepositAckDecoder();
        private final BalanceUpdateDecoder balance = new BalanceUpdateDecoder();
        private final BalanceUpdateBatchDecoder balanceBatch = new BalanceUpdateBatchDecoder();
        private final LedgerPageDecoder ledgerPage = new LedgerPageDecoder();
        private final LedgerPageEndDecoder pageEnd = new LedgerPageEndDecoder();
        private final WithdrawAckDecoder withdrawAck = new WithdrawAckDecoder();

        @Override
        public void onMessage(long clusterSessionId, long timestamp, DirectBuffer buffer,
                              int offset, int length, Header aeronHeader) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case DepositAckDecoder.TEMPLATE_ID:
                    depositAck.wrapAndApplyHeader(buffer, offset, header);
                    lastDepositAckCorrelation.set(depositAck.correlationId());
                    depositAcks.incrementAndGet();
                    break;
                case BalanceUpdateDecoder.TEMPLATE_ID:
                    balance.wrapAndApplyHeader(buffer, offset, header);
                    lastAvailable.set(balance.available());
                    lastLocked.set(balance.locked());
                    balanceUpdateEntries.incrementAndGet();
                    break;
                case BalanceUpdateBatchDecoder.TEMPLATE_ID:
                    balanceBatch.wrapAndApplyHeader(buffer, offset, header);
                    for (final BalanceUpdateBatchDecoder.UpdatesDecoder u : balanceBatch.updates()) {
                        lastAvailable.set(u.available());
                        lastLocked.set(u.locked());
                        balanceUpdateEntries.incrementAndGet();
                    }
                    break;
                case LedgerPageDecoder.TEMPLATE_ID:
                    ledgerPage.wrapAndApplyHeader(buffer, offset, header);
                    ledgerPage.users().forEach(u -> { });
                    for (final LedgerPageDecoder.BalancesDecoder b : ledgerPage.balances()) {
                        lastPageAvailable.set(b.available());
                        pageBalances.incrementAndGet();
                    }
                    break;
                case LedgerPageEndDecoder.TEMPLATE_ID:
                    pageEnd.wrapAndApplyHeader(buffer, offset, header);
                    lastPageEndCorrelation.set(pageEnd.correlationId());
                    lastPageEndBalances.set(pageEnd.balances());
                    pageEnds.incrementAndGet();
                    break;
                case WithdrawAckDecoder.TEMPLATE_ID:
                    withdrawAck.wrapAndApplyHeader(buffer, offset, header);
                    lastWithdrawAckCorrelation.set(withdrawAck.correlationId());
                    withdrawAcks.incrementAndGet();
                    break;
                default:
                    break;
            }
        }
    }

    @Test
    public void requestScopedEgressReachesOnlyTheOriginSession() throws Exception {
        final File tmp = new File(System.getProperty("java.io.tmpdir"),
                "core-request-origin-" + PORT_BASE);
        IoUtil.delete(tmp, true);
        final String aeronDir = new File(tmp, "driver").getAbsolutePath();
        final File baseDir = new File(tmp, "node0");

        final List<String> hosts = List.of("localhost");
        final CoreClusteredService service = new CoreClusteredService();
        final ClusterConfig cfg = ClusterConfig.create(TestAuth.memberEnv(), 0, hosts, PORT_BASE, baseDir, service);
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
        AeronCluster clientA = null;
        AeronCluster clientB = null;
        AeronCluster clientC = null;
        final RecordingEgress egressA = new RecordingEgress();
        final RecordingEgress egressB = new RecordingEgress();
        final RecordingEgress egressC = new RecordingEgress();
        try {
            mediaDriver = ClusteredMediaDriver.launch(
                    cfg.mediaDriverContext().dirDeleteOnStart(true).dirDeleteOnShutdown(true)
                            .mtuLength(8192),
                    cfg.archiveContext(),
                    cfg.consensusModuleContext());
            container = ClusteredServiceContainer.launch(cfg.clusteredServiceContext());
            // the behaviour-5 genesis: nothing moves money before it
            CoreRestoreRig.adoptOnce(aeronDir, ClusterConfig.ingressEndpoints(hosts, PORT_BASE,
                    ClusterConfig.CLIENT_FACING_PORT_OFFSET), ShadowClusterRig.GENESIS);

            clientA = connect(egressA, aeronDir, hosts);
            clientB = connect(egressB, aeronDir, hosts);
            final AeronCluster a = clientA;
            final AeronCluster b = clientB;
            // Ingress is ordered per session: A's registration is applied before A's deposit. B's must be applied before
            // A's deposit too, across sessions: B's own (empty) ledger page answering proves it.
            offer(a, encodeRegisterMoneyChannels());
            offer(b, encodeRegisterMoneyChannels());
            offer(b, encodeRequestLedgerPage(0xB0L));
            pumpUntil(() -> egressB.lastPageEndCorrelation.get() == 0xB0L, "B subscribed", a, b);
            egressB.pageEnds.set(0); // the warm-up reply is not one of the steps below

            // ---- (a) A's deposit: ack to A only, live BalanceUpdate to both ----
            offer(a, encodeDeposit(0xA1L, USER_A, Asset.USD.id(), FixedPoint.fromDouble(100.0)));
            pumpUntil(() -> egressA.depositAcks.get() >= 1
                            && egressA.balanceUpdateEntries.get() >= 1
                            && egressB.balanceUpdateEntries.get() >= 1,
                    "deposit ack to A + balance update to both", a, b);
            assertEquals(0xA1L, egressA.lastDepositAckCorrelation.get());
            assertEquals(1, egressA.balanceUpdateEntries.get());
            // B saw the deposit's BalanceUpdate. Its queue is ordered and the ack (enqueued first)
            // never arrived: the ack was never queued for B, not merely still in flight.
            assertEquals("foreign DepositAck must not reach B", 0, egressB.depositAcks.get());
            assertEquals(1, egressB.balanceUpdateEntries.get());
            assertEquals(FixedPoint.fromDouble(100.0), egressB.lastAvailable.get());

            // ---- (b) B's ledger page: rows + end to B only ----
            offer(b, encodeRequestLedgerPage(0xB1L));
            pumpUntil(() -> egressB.pageEnds.get() >= 1, "ledger page to B", a, b);
            assertEquals(0xB1L, egressB.lastPageEndCorrelation.get());
            assertEquals("one non-zero (user,asset) exists", 1, egressB.lastPageEndBalances.get());
            assertEquals("B: the page's balance", 1, egressB.pageBalances.get());
            assertEquals("the end of the page must not reach A", 0, egressA.pageEnds.get());
            assertEquals("the page must not reach A", 0, egressA.pageBalances.get());

            // ...and live updates after the query still broadcast: A deposits again, BOTH see it.
            offer(a, encodeDeposit(0xA2L, USER_A, Asset.USD.id(), FixedPoint.fromDouble(50.0)));
            final long avail150 = FixedPoint.fromDouble(150.0);
            pumpUntil(() -> egressA.depositAcks.get() >= 2
                            && egressA.lastAvailable.get() == avail150
                            && egressB.lastAvailable.get() == avail150,
                    "post-query live update to both", a, b);
            assertEquals(0xA2L, egressA.lastDepositAckCorrelation.get());
            // A's ordered stream has advanced past the query window with no page frame: the
            // reply was never queued for A.
            assertEquals(2, egressA.balanceUpdateEntries.get());
            assertEquals(2, egressB.balanceUpdateEntries.get());
            assertEquals(0, egressA.pageBalances.get());
            assertEquals(0, egressA.pageEnds.get());
            assertEquals(0, egressB.depositAcks.get());

            // ---- (c) A's withdrawal: WithdrawAck to A only, the withdrawal's BalanceUpdate to both ----
            offer(a, encodeWithdraw(7777L, USER_A, Asset.USD.id(), FixedPoint.fromDouble(25.0)));
            pumpUntil(() -> egressA.withdrawAcks.get() >= 1
                            && egressA.balanceUpdateEntries.get() >= 3
                            && egressB.balanceUpdateEntries.get() >= 3,
                    "withdraw ack to A + balance update to both", a, b);
            assertEquals(7777L, egressA.lastWithdrawAckCorrelation.get());
            assertEquals("foreign WithdrawAck must not reach B", 0, egressB.withdrawAcks.get());
            assertEquals(1, egressA.withdrawAcks.get());
            final long avail125 = FixedPoint.fromDouble(125.0);
            assertEquals(avail125, egressA.lastAvailable.get());
            assertEquals(avail125, egressB.lastAvailable.get());
            assertEquals(0L, egressA.lastLocked.get());
            assertEquals(0L, egressB.lastLocked.get());

            // ---- (d) narrow subscription: replies bypass the mask, the mask still narrows broadcast ----
            clientC = connect(egressC, aeronDir, hosts);
            final AeronCluster c = clientC;
            // Ingress is ordered per session: the registration is applied before the query below lands.
            offer(c, encodeRegisterAcksAndSettlements());
            offer(c, encodeRequestLedgerPage(0xC1L));
            pumpUntil(() -> egressC.pageEnds.get() >= 1,
                    "ledger page to narrow-subscribed C", a, b, c);
            assertEquals(0xC1L, egressC.lastPageEndCorrelation.get());
            assertEquals("one non-zero (user,asset) exists", 1, egressC.lastPageEndBalances.get());
            assertEquals("reply entries reach the asker despite its mask",
                    1, egressC.pageBalances.get());
            assertEquals(avail125, egressC.lastPageAvailable.get());

            // C's own deposit: the ack (origin-routed) reaches C; the live update broadcasts to the
            // full-subscribed pair and must NOT reach C. Then A deposits: same shape from the other side.
            offer(c, encodeDeposit(0xC2L, USER_A, Asset.USD.id(), FixedPoint.fromDouble(10.0)));
            final long avail135 = FixedPoint.fromDouble(135.0);
            pumpUntil(() -> egressC.depositAcks.get() >= 1
                            && egressA.lastAvailable.get() == avail135
                            && egressB.lastAvailable.get() == avail135,
                    "C's deposit ack to C + its live update to A and B", a, b, c);
            assertEquals(0xC2L, egressC.lastDepositAckCorrelation.get());

            offer(a, encodeDeposit(0xA3L, USER_A, Asset.USD.id(), FixedPoint.fromDouble(5.0)));
            final long avail140 = FixedPoint.fromDouble(140.0);
            pumpUntil(() -> egressA.lastAvailable.get() == avail140
                            && egressB.lastAvailable.get() == avail140,
                    "post-subscription live update to the full-subscribed pair", a, b, c);
            assertEquals(0xA3L, egressA.lastDepositAckCorrelation.get());
            // A's and B's ordered streams have advanced past C's query window with no page
            // frames and exact broadcast counts: C's reply was never queued for them.
            assertEquals(0, egressA.pageEnds.get());
            assertEquals(1, egressB.pageEnds.get());
            assertEquals(5, egressA.balanceUpdateEntries.get());
            assertEquals(5, egressB.balanceUpdateEntries.get());

            // C's negative rides its own ordered queue: a second query fences everything before it.
            // Had either live update above been (wrongly) queued for C, it would precede this reply.
            offer(c, encodeRequestLedgerPage(0xC3L));
            pumpUntil(() -> egressC.pageEnds.get() >= 2, "second ledger page to C", a, b, c);
            assertEquals(0xC3L, egressC.lastPageEndCorrelation.get());
            assertEquals("C: two pages of one balance", 2, egressC.pageBalances.get());
            assertEquals("and NO broadcast: its mask still narrows the firehose", 0, egressC.balanceUpdateEntries.get());
            assertEquals(avail140, egressC.lastPageAvailable.get());
            assertEquals("no foreign ack reached C", 1, egressC.depositAcks.get());
            assertEquals(0, egressC.withdrawAcks.get());
        } finally {
            CloseHelper.quietClose(clientA);
            CloseHelper.quietClose(clientB);
            CloseHelper.quietClose(clientC);
            CloseHelper.quietClose(container);
            CloseHelper.quietClose(mediaDriver);
            IoUtil.delete(tmp, true);
        }
    }

    private static AeronCluster connect(final EgressListener listener, final String aeronDir,
                                        final List<String> hosts) {
        return AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(TestAuth.credentials(SessionClass.TOOL))
                .egressListener(listener)
                .egressChannel("aeron:udp?endpoint=localhost:0")
                .ingressChannel("aeron:udp?term-length=16m|mtu=8192")
                .aeronDirectoryName(aeronDir)
                .ingressEndpoints(ClusterConfig.ingressEndpoints(
                        hosts, PORT_BASE, ClusterConfig.CLIENT_FACING_PORT_OFFSET))
                .messageTimeoutNs(TimeUnit.SECONDS.toNanos(10)));
    }

    /** Poll EVERY session until the condition holds — so "did not receive" is absence, not lag. */
    private static void pumpUntil(final BooleanSupplier condition, final String what,
                                  final AeronCluster... clients) {
        final long deadline = System.currentTimeMillis() + 15_000;
        final BackoffIdleStrategy idle = new BackoffIdleStrategy();
        while (!condition.getAsBoolean()) {
            assertTrue("timed out waiting for: " + what, System.currentTimeMillis() < deadline);
            for (final AeronCluster client : clients) {
                client.pollEgress();
            }
            idle.idle();
        }
    }

    // ---- ingress SBE encoding ----

    private final UnsafeBuffer ingress = new UnsafeBuffer(new byte[256]);
    private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
    private final DepositEncoder depositEnc = new DepositEncoder();
    private final WithdrawEncoder withdrawEnc = new WithdrawEncoder();
    private final RequestLedgerPageEncoder ledgerPageEnc = new RequestLedgerPageEncoder();
    private final RegisterSessionEncoder registerEnc = new RegisterSessionEncoder();

    private int encodeDeposit(long correlationId, long userId, int assetId, long amount) {
        depositEnc.wrapAndApplyHeader(ingress, 0, headerEnc)
                .correlationId(correlationId).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0).requestIdLow(0);
        return MessageHeaderEncoder.ENCODED_LENGTH + depositEnc.encodedLength();
    }

    private int encodeWithdraw(long correlationId, long userId, int assetId, long amount) {
        withdrawEnc.wrapAndApplyHeader(ingress, 0, headerEnc)
                .correlationId(correlationId).userId(userId).assetId(assetId).amount(amount).requestIdHigh(0)
                .requestIdLow(0);
        return MessageHeaderEncoder.ENCODED_LENGTH + withdrawEnc.encodedLength();
    }

    private int encodeRequestLedgerPage(long correlationId) {
        ledgerPageEnc.wrapAndApplyHeader(ingress, 0, headerEnc).correlationId(correlationId).changedSince(0L)
                .afterUserId(0L).maxRows(4_096);
        return MessageHeaderEncoder.ENCODED_LENGTH + ledgerPageEnc.encodedLength();
    }

    private int encodeRegisterMoneyChannels() {
        final int length = encodeRegister();
        registerEnc.channels().clear().acks(true).balances(true).settlements(true).snapshots(true);
        return length;
    }

    /** The bridge's real-world mask: acks + settlements, neither BALANCES nor SNAPSHOTS. */
    private int encodeRegisterAcksAndSettlements() {
        final int length = encodeRegister();
        registerEnc.channels().clear().acks(true).settlements(true);
        return length;
    }

    private int encodeRegister() {
        registerEnc.wrapAndApplyHeader(ingress, 0, headerEnc).correlationId(0L).sessionClass(SessionClass.TOOL)
                .readerKind((short) 0).resumable(BoolFlag.TRUE).identity(0L).sourceEpoch(0L);
        return MessageHeaderEncoder.ENCODED_LENGTH + registerEnc.encodedLength();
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
