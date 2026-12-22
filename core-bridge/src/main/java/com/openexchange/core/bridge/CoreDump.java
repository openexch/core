// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.MediaDriverProbe;
import com.openexchange.core.infrastructure.generated.BalanceSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateBatchDecoder;
import com.openexchange.core.infrastructure.generated.BalanceUpdateDecoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotBatchDecoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.HoldSnapshotEntryDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionEncoder;
import com.openexchange.core.infrastructure.generated.RequestBalanceSnapshotEncoder;
import com.openexchange.core.infrastructure.generated.RequestHoldSnapshotEncoder;
import io.aeron.CommonContext;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.PrintStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * CoreDump: a one-shot, READ-ONLY snapshot of the core ledger, printed as a single JSON
 * document on stdout, for the {@code money-check} cutover-soak guardrail (tools repo).
 *
 * <p>It connects an Aeron cluster client (mirroring {@link CoreFeedClient#connect}), sends three
 * read-only requests — {@code RequestBalanceSnapshot}, {@code RequestHoldSnapshot} and
 * {@code QueryFeedPosition} — and collects the streamed {@code BalanceUpdate} /
 * {@code HoldSnapshotEntry} egress up to the matching {@code *End} / {@code FeedPositionReport}
 * messages. All three requests are deterministic no-ops on core state.</p>
 *
 * <p>Output (stdout, exactly one line):</p>
 * <pre>
 * {"balances":[{"userId":..,"assetId":..,"available":..,"locked":..}, ...],
 *  "holds":[{"orderId":..,"userId":..,"assetId":..,"remaining":..}, ...],
 *  "consumePosition":.., "lastAppliedTradeId":..}
 * </pre>
 *
 * <p>Exit codes: {@code 0} = snapshot printed; {@code 3} = the 30 s overall snapshot deadline
 * elapsed before all three responses arrived (e.g. no core leader); {@code 4} = the core refused one of the requests
 * (e.g. a key limited to some users), reported with the core's reason as soon as it arrives; {@code 1} = the start
 * was refused before any request was sent (a missing or invalid {@code COREDUMP_DRIVER_MODE} / {@code AERON_DIR}, or
 * no active external media driver at {@code AERON_DIR}). Diagnostics go to stderr only, so stdout is
 * always clean JSON for the consumer to parse.</p>
 *
 * <p>The media driver is chosen by {@link CoreDumpDriver}: embedded (its own driver in a per-pid
 * {@code /dev/shm} directory, deleted on exit) or external (the aeronmd at {@code AERON_DIR}).</p>
 *
 * <p>Invoked as {@code java -jar core-bridge.jar dump} (dispatched by {@link BridgeMain}).</p>
 */
public final class CoreDump {

    private static final long OVERALL_TIMEOUT_MS = 30_000;
    private static final int EXIT_OK = 0;
    private static final int EXIT_TIMEOUT = 3;
    /** The core refused a request: 4, like {@link CoreOrderDump}. */
    static final int EXIT_CORE_REFUSED = 4;
    /** A refused setting (COREDUMP_DRIVER_MODE, AERON_DIR, the bridge settings): 78, like every engine process. */
    static final int EXIT_SETTING_REFUSED = com.openexchange.core.config.RetiredSettings.EXIT_CONFIG;
    /** The state of the host (no active media driver at AERON_DIR): 1. */
    static final int EXIT_REFUSED = 1;

    private CoreDump() {
    }

    public static void main(final String[] args) {
        com.openexchange.core.config.RetiredSettings.refuseRetired("core-bridge.jar dump");
        System.exit(run(args));
    }

    /**
     * @return process exit code (0 ok, 78 a refused setting, 1 no active driver, 3 timeout, 4 the core refused). Prints
     *         the JSON snapshot to stdout on success.
     */
    public static int run(final String[] args) {
        final CoreDumpDriver driverChoice;
        final BridgeConfig config;
        try {
            driverChoice = CoreDumpDriver.fromEnv();
            config = BridgeConfig.fromEnv();
        } catch (final IllegalArgumentException e) {
            System.err.println("CoreDump: refusing to start: " + e.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        return run(driverChoice, config, System::getenv, MediaDriver::launch, System.out);
    }

    /**
     * The dump on an already chosen driver. {@code env} is the lookup of the tool's credential
     * ({@code CORE_AUTH_CREDENTIAL}: {@code System::getenv} in production). {@code launcher} starts the embedded
     * driver; it is a parameter so a test can see whether one was started (it never is in external mode).
     */
    static int run(final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env,
                   final Function<MediaDriver.Context, MediaDriver> launcher, final PrintStream out) {
        final SnapshotCollector collector = new SnapshotCollector();
        // the credential first: unset, malformed or a set -Dcore.auth.credential is a refused setting, before any driver
        final com.openexchange.cluster.auth.ClusterCredentials credentials;
        try {
            credentials = com.openexchange.core.auth.CoreAuth.requireCredential(env);
        } catch (final IllegalStateException refused) {
            System.err.println("CoreDump: refusing to start: " + refused.getMessage());
            return EXIT_SETTING_REFUSED;
        }

        final MediaDriver driver;
        final String aeronDir;
        if (driverChoice.mode == CoreDumpDriver.Mode.EXTERNAL) {
            // Attach to the box's aeronmd; launch nothing. A one-shot tool does not wait for a driver to come up:
            // no active driver at AERON_DIR refuses the start at once (not a snapshot timeout).
            if (!externalDriverActive(driverChoice.aeronDir)) {
                System.err.println("CoreDump: refusing to start: no active media driver at "
                        + CoreDumpDriver.AERON_DIR_ENV + "=" + driverChoice.aeronDir);
                return EXIT_REFUSED;
            }
            driver = null;
            aeronDir = driverChoice.aeronDir;
        } else {
            // Own embedded media driver (SHARED, backoff-idle by nature) in its own /dev/shm dir, so
            // CoreDump can run alongside the bridge/OMS without touching their drivers.
            driver = launcher.apply(new MediaDriver.Context()
                    .aeronDirectoryName("/dev/shm/aeron-aedump-" + ProcessHandle.current().pid())
                    .threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            aeronDir = driver.aeronDirectoryName();
        }

        AeronCluster cluster = null;
        try {
            cluster = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(credentials.sessionSupplier())
                    .messageTimeoutNs(java.util.concurrent.TimeUnit.SECONDS.toNanos(8))
                    .aeronDirectoryName(aeronDir)
                    .ingressChannel("aeron:udp?term-length=4m")
                    .ingressEndpoints(CoreFeedClient.ingressEndpoints(config.coreClusterAddresses, config.corePortBase))
                    // Ephemeral egress port (never collides with bridge 9394 / OMS 9393). Host is
                    // config.localHost so a cross-host dump reaches the core leader's egress reply;
                    // "localhost" (co-resident default) is only correct when run ON a core node.
                    .egressChannel("aeron:udp?endpoint=" + config.localHost + ":0")
                    .egressListener(collector)
                    .errorHandler(t -> t.printStackTrace(System.err)));

            final long giveUpWallMs = System.currentTimeMillis() + OVERALL_TIMEOUT_MS;
            sendRequests(cluster, collector, giveUpWallMs);

            final IdleStrategy idle = new BackoffIdleStrategy();
            while (!collector.complete()) {
                if (collector.refusal() != null) {
                    System.err.println("CoreDump: " + collector.refusal());
                    return EXIT_CORE_REFUSED;
                }
                if (System.currentTimeMillis() > giveUpWallMs) {
                    System.err.println("CoreDump: snapshot incomplete after " + OVERALL_TIMEOUT_MS + "ms "
                            + collector.progress());
                    return EXIT_TIMEOUT;
                }
                final int work = cluster.pollEgress();
                idle.idle(work);
            }
            out.println(collector.toJson());
            return EXIT_OK;
        } catch (final io.aeron.exceptions.TimeoutException | IllegalStateException e) {
            // No leader reachable / could not send or complete the snapshot within budget: a
            // "no snapshot" condition, not a crash. Same exit code as the poll-loop timeout.
            System.err.println("CoreDump: could not obtain a snapshot within the timeout: " + e.getMessage());
            return EXIT_TIMEOUT;
        } finally {
            CloseHelper.quietClose(cluster);
            CloseHelper.quietClose(driver);
        }
    }

    /** True when the driver at {@code dir} has a cnc.dat with a fresh heartbeat (a dead driver's file is not enough). */
    private static boolean externalDriverActive(final String dir) {
        // not initialised yet, or deleted by a driver restarting on the directory: not active
        return MediaDriverProbe.active(new File(dir), new CommonContext().driverTimeoutMs());
    }

    /** Encode + offer the three read-only requests, retrying past backpressure within the deadline. */
    private static void sendRequests(final AeronCluster cluster, final SnapshotCollector collector,
                                     final long giveUpWallMs) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[64]);
        final MessageHeaderEncoder header = new MessageHeaderEncoder();

        final RequestBalanceSnapshotEncoder bal = new RequestBalanceSnapshotEncoder();
        bal.wrapAndApplyHeader(buf, 0, header).correlationId(collector.balanceCorr);
        offerBlocking(cluster, buf, MessageHeaderEncoder.ENCODED_LENGTH + bal.encodedLength(), giveUpWallMs);

        final RequestHoldSnapshotEncoder hold = new RequestHoldSnapshotEncoder();
        hold.wrapAndApplyHeader(buf, 0, header).correlationId(collector.holdCorr);
        offerBlocking(cluster, buf, MessageHeaderEncoder.ENCODED_LENGTH + hold.encodedLength(), giveUpWallMs);

        final QueryFeedPositionEncoder pos = new QueryFeedPositionEncoder();
        pos.wrapAndApplyHeader(buf, 0, header).correlationId(collector.posCorr);
        offerBlocking(cluster, buf, MessageHeaderEncoder.ENCODED_LENGTH + pos.encodedLength(), giveUpWallMs);
    }

    private static void offerBlocking(final AeronCluster cluster, final DirectBuffer buffer,
                                      final int length, final long giveUpWallMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() <= giveUpWallMs) {
            if (cluster.offer(buffer, 0, length) > 0) {
                return;
            }
            cluster.pollEgress(); // keep the session serviced while backpressured
            idle.idle();
        }
        throw new IllegalStateException("CoreDump: failed to offer a snapshot request before the deadline");
    }

    // ---------------------------------------------------------------------
    // Egress collector — decouples decode+accumulate+JSON from the Aeron plumbing so it is
    // unit-testable against hand-built SBE messages (see CoreDumpTest).
    // ---------------------------------------------------------------------
    static final class SnapshotCollector implements EgressListener {

        final long balanceCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        final long holdCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        final long posCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);

        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final BalanceUpdateDecoder balanceDec = new BalanceUpdateDecoder();
        private final BalanceUpdateBatchDecoder balanceBatchDec = new BalanceUpdateBatchDecoder();
        private final BalanceSnapshotEndDecoder balanceEndDec = new BalanceSnapshotEndDecoder();
        private final HoldSnapshotEntryDecoder holdDec = new HoldSnapshotEntryDecoder();
        private final HoldSnapshotBatchDecoder holdBatchDec = new HoldSnapshotBatchDecoder();
        private final HoldSnapshotEndDecoder holdEndDec = new HoldSnapshotEndDecoder();
        private final FeedPositionReportDecoder posDec = new FeedPositionReportDecoder();
        private final OrderRejectDecoder rejectDec = new OrderRejectDecoder();

        // BalanceUpdate carries no correlationId, so a live settle's update is indistinguishable
        // from a snapshot entry; dedup last-write-wins per (user,asset), insertion-ordered.
        private final Map<Long, long[]> balances = new LinkedHashMap<>(); // key -> {userId, assetId, available, locked}
        private final Map<Long, long[]> holds = new LinkedHashMap<>();     // key -> {orderId, userId, assetId, remaining}

        private boolean balancesEnd;
        private boolean holdsEnd;
        private boolean positionSeen;
        private long consumePosition;
        private long lastAppliedTradeId;
        private String refusal;

        private static long balanceKey(final long userId, final int assetId) {
            return (userId << 20) ^ (assetId & 0xFFFFFFFFL); // deterministic dedup key
        }

        @Override
        public void onMessage(final long clusterSessionId, final long timestamp, final DirectBuffer buffer,
                              final int offset, final int length, final Header aeronHeader) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case BalanceUpdateDecoder.TEMPLATE_ID: {
                    if (balancesEnd) {
                        return; // ignore any live update after the snapshot terminator
                    }
                    balanceDec.wrapAndApplyHeader(buffer, offset, header);
                    final long uid = balanceDec.userId();
                    final int asset = balanceDec.assetId();
                    balances.put(balanceKey(uid, asset),
                            new long[]{uid, asset, balanceDec.available(), balanceDec.locked()});
                    break;
                }
                case BalanceUpdateBatchDecoder.TEMPLATE_ID: {
                    // v5: the snapshot answer arrives as batch chunks; each entry is one BalanceUpdate.
                    if (balancesEnd) {
                        return;
                    }
                    balanceBatchDec.wrapAndApplyHeader(buffer, offset, header);
                    for (final BalanceUpdateBatchDecoder.UpdatesDecoder u : balanceBatchDec.updates()) {
                        final long uid = u.userId();
                        final int asset = u.assetId();
                        balances.put(balanceKey(uid, asset),
                                new long[]{uid, asset, u.available(), u.locked()});
                    }
                    break;
                }
                case BalanceSnapshotEndDecoder.TEMPLATE_ID: {
                    balanceEndDec.wrapAndApplyHeader(buffer, offset, header);
                    if (balanceEndDec.correlationId() == balanceCorr) {
                        balancesEnd = true;
                    }
                    break;
                }
                case HoldSnapshotEntryDecoder.TEMPLATE_ID: {
                    if (holdsEnd) {
                        return;
                    }
                    holdDec.wrapAndApplyHeader(buffer, offset, header);
                    holds.put(holdDec.orderId(),
                            new long[]{holdDec.orderId(), holdDec.userId(), holdDec.assetId(), holdDec.remaining()});
                    break;
                }
                case HoldSnapshotBatchDecoder.TEMPLATE_ID: {
                    // v5: the hold snapshot arrives as batch chunks; each entry is one HoldSnapshotEntry.
                    if (holdsEnd) {
                        return;
                    }
                    holdBatchDec.wrapAndApplyHeader(buffer, offset, header);
                    for (final HoldSnapshotBatchDecoder.HoldsDecoder h : holdBatchDec.holds()) {
                        holds.put(h.orderId(),
                                new long[]{h.orderId(), h.userId(), h.assetId(), h.remaining()});
                    }
                    break;
                }
                case HoldSnapshotEndDecoder.TEMPLATE_ID: {
                    holdEndDec.wrapAndApplyHeader(buffer, offset, header);
                    if (holdEndDec.correlationId() == holdCorr) {
                        holdsEnd = true;
                    }
                    break;
                }
                case FeedPositionReportDecoder.TEMPLATE_ID: {
                    posDec.wrapAndApplyHeader(buffer, offset, header);
                    if (posDec.correlationId() == posCorr) {
                        consumePosition = posDec.consumePosition();
                        lastAppliedTradeId = posDec.lastAppliedTradeId();
                        positionSeen = true;
                    }
                    break;
                }
                case OrderRejectDecoder.TEMPLATE_ID: {
                    rejectDec.wrapAndApplyHeader(buffer, offset, header);
                    final long corr = rejectDec.correlationId();
                    final String request = corr == balanceCorr ? "balance snapshot" : corr == holdCorr ? "hold snapshot"
                            : corr == posCorr ? "feed position" : null;
                    if (request != null && refusal == null) {
                        refusal = "the core refused the " + request + ": reason " + rejectDec.reason()
                                + " (the dump needs a TOOL or ADMIN key with users=*)";
                    }
                    break;
                }
                default:
                    break;
            }
        }

        /** The first refusal of one of this dump's requests, or null. */
        String refusal() {
            return refusal;
        }

        boolean complete() {
            return balancesEnd && holdsEnd && positionSeen;
        }

        String progress() {
            return "(balances=" + balances.size() + (balancesEnd ? "/end" : "")
                    + " holds=" + holds.size() + (holdsEnd ? "/end" : "")
                    + " position=" + positionSeen + ")";
        }

        String toJson() {
            final StringBuilder sb = new StringBuilder(256);
            sb.append("{\"balances\":[");
            boolean first = true;
            for (final long[] b : balances.values()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                sb.append("{\"userId\":").append(b[0])
                        .append(",\"assetId\":").append(b[1])
                        .append(",\"available\":").append(b[2])
                        .append(",\"locked\":").append(b[3]).append('}');
            }
            sb.append("],\"holds\":[");
            first = true;
            for (final long[] h : holds.values()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                sb.append("{\"orderId\":").append(h[0])
                        .append(",\"userId\":").append(h[1])
                        .append(",\"assetId\":").append(h[2])
                        .append(",\"remaining\":").append(h[3]).append('}');
            }
            sb.append("],\"consumePosition\":").append(consumePosition)
                    .append(",\"lastAppliedTradeId\":").append(lastAppliedTradeId)
                    .append('}');
            return sb.toString();
        }
    }
}
