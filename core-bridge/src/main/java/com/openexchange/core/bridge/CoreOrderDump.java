// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.MediaDriverProbe;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.RequestOrderSnapshotEncoder;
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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * CoreOrderDump: a one-shot, READ-ONLY snapshot of every order the core holds, printed as a single JSON document on
 * stdout, for the money check (tools repo, {@code money-check}). It is the order side of {@link CoreDump}: the money
 * check recomputes each live order's hold from these rows and compares it with the core's hold entries.
 *
 * <p>It connects an Aeron cluster client as {@link CoreDump} does and pages {@code RequestOrderSnapshot} (53) with
 * {@code userId 0} (every user: the core answers that only to an ADMIN session) from order id 0 until the core's
 * {@code OrderSnapshotEnd} says {@code nextOrderId 0}. Each page is one request with its own correlation id; batch rows
 * and terminators of another correlation id are ignored. The request is a deterministic no-op on core state.</p>
 *
 * <p>Output (stdout, exactly one line):</p>
 * <pre>
 * {"pages":1,"count":1,"asOfLogPosition":4096,"orders":[{"order":..,"user":..,"market":..,"status":"NEW","side":"BUY",
 *  "type":"LIMIT","tif":"GTC","price":..,"quantity":..,"filled":..,"remaining":..,"stop_price":..,"display_qty":..,
 *  "expires_at_us":..,"hold_asset":..,"hold_amount":..,"me_order_id":..,"hidden_qty":..,"slice_seq":..,"budget":..}]}
 * </pre>
 * {@code asOfLogPosition} is the last page's: pages are read one after another, so a caller that needs one instant reads
 * twice and compares (the money check does).
 *
 * <p>Exit codes: {@code 0} printed; {@code 3} the 30 s deadline passed before the last page (e.g. no core leader);
 * {@code 4} the core refused the request (an {@code OrderReject} for it: a key that is not ADMIN), or answered a row
 * this tool cannot name (an enum value outside the schema), or a page whose rows are not exactly the ones its
 * {@code OrderSnapshotEnd} accounts for (their number is not its {@code entryCount}, they are not strictly ascending
 * after the cursor, or the last one is not its {@code nextOrderId}: the core's egress can drop a queued batch and still
 * deliver the End); {@code 78} a refused setting (the driver mode, the bridge
 * settings, the credential); {@code 1} no active external media driver at {@code AERON_DIR}. Diagnostics go to stderr
 * only; nothing is printed on stdout unless the whole snapshot was read.</p>
 *
 * <p>The driver and the core's address are the {@link CoreDump} settings ({@code COREDUMP_DRIVER_MODE},
 * {@code AERON_DIR}, {@link BridgeConfig}); the credential is {@code CORE_AUTH_CREDENTIAL}, an ADMIN key.
 * Invoked as {@code java -jar core-bridge.jar order-dump} (dispatched by {@link BridgeMain}).</p>
 */
public final class CoreOrderDump {

    private static final long OVERALL_TIMEOUT_MS = 30_000;
    static final int EXIT_OK = 0;
    static final int EXIT_TIMEOUT = 3;
    static final int EXIT_CORE_REFUSED = 4;
    static final int EXIT_SETTING_REFUSED = com.openexchange.core.config.RetiredSettings.EXIT_CONFIG;
    static final int EXIT_REFUSED = 1;
    /** A bound on the pages of one dump: a core that never answers nextOrderId 0 is a refusal, not a loop. */
    static final int MAX_PAGES = 1_000_000;

    private CoreOrderDump() {
    }

    public static int run(final String[] args) {
        if (args.length != 0) {
            System.err.println("CoreOrderDump: refusing to start: order-dump takes no arguments");
            return BridgeMain.EXIT_USAGE;
        }
        final CoreDumpDriver driverChoice;
        final BridgeConfig config;
        try {
            driverChoice = CoreDumpDriver.fromEnv();
            config = BridgeConfig.fromEnv();
        } catch (final IllegalArgumentException e) {
            System.err.println("CoreOrderDump: refusing to start: " + e.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        return run(driverChoice, config, System::getenv, MediaDriver::launch, System.out);
    }

    static int run(final CoreDumpDriver driverChoice, final BridgeConfig config, final Function<String, String> env,
                   final Function<MediaDriver.Context, MediaDriver> launcher, final PrintStream out) {
        final com.openexchange.cluster.auth.ClusterCredentials credentials;
        try {
            credentials = com.openexchange.core.auth.CoreAuth.requireCredential(env);
        } catch (final IllegalStateException refused) {
            System.err.println("CoreOrderDump: refusing to start: " + refused.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        final MediaDriver driver;
        final String aeronDir;
        if (driverChoice.mode == CoreDumpDriver.Mode.EXTERNAL) {
            if (!MediaDriverProbe.active(new File(driverChoice.aeronDir), new CommonContext().driverTimeoutMs())) {
                System.err.println("CoreOrderDump: refusing to start: no active media driver at "
                        + CoreDumpDriver.AERON_DIR_ENV + "=" + driverChoice.aeronDir);
                return EXIT_REFUSED;
            }
            driver = null;
            aeronDir = driverChoice.aeronDir;
        } else {
            driver = launcher.apply(new MediaDriver.Context()
                    .aeronDirectoryName("/dev/shm/aeron-aeorders-" + ProcessHandle.current().pid())
                    .threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            aeronDir = driver.aeronDirectoryName();
        }
        final OrderCollector collector = new OrderCollector();
        AeronCluster cluster = null;
        try {
            cluster = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(credentials.sessionSupplier())
                    .messageTimeoutNs(java.util.concurrent.TimeUnit.SECONDS.toNanos(8))
                    .aeronDirectoryName(aeronDir)
                    .ingressChannel("aeron:udp?term-length=4m")
                    .ingressEndpoints(CoreFeedClient.ingressEndpoints(config.coreClusterAddresses, config.corePortBase))
                    .egressChannel("aeron:udp?endpoint=" + config.localHost + ":0")
                    .egressListener(collector)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            final long giveUpWallMs = System.currentTimeMillis() + OVERALL_TIMEOUT_MS;
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[64]);
            final MessageHeaderEncoder header = new MessageHeaderEncoder();
            final IdleStrategy idle = new BackoffIdleStrategy();
            while (!collector.done()) {
                final long corr = collector.nextPage();
                final RequestOrderSnapshotEncoder req = new RequestOrderSnapshotEncoder();
                req.wrapAndApplyHeader(buf, 0, header).correlationId(corr).userId(0).fromOrderId(collector.fromOrderId());
                offerBlocking(cluster, buf, MessageHeaderEncoder.ENCODED_LENGTH + req.encodedLength(), giveUpWallMs);
                while (collector.pageOpen()) {
                    if (System.currentTimeMillis() > giveUpWallMs) {
                        System.err.println("CoreOrderDump: snapshot incomplete after " + OVERALL_TIMEOUT_MS + "ms "
                                + collector.progress());
                        return EXIT_TIMEOUT;
                    }
                    idle.idle(cluster.pollEgress());
                }
                if (collector.refusal() != null) {
                    System.err.println("CoreOrderDump: " + collector.refusal());
                    return EXIT_CORE_REFUSED;
                }
            }
            out.println(collector.toJson());
            return EXIT_OK;
        } catch (final io.aeron.exceptions.TimeoutException | IllegalStateException e) {
            System.err.println("CoreOrderDump: could not obtain a snapshot within the timeout: " + e.getMessage());
            return EXIT_TIMEOUT;
        } finally {
            CloseHelper.quietClose(cluster);
            CloseHelper.quietClose(driver);
        }
    }

    private static void offerBlocking(final AeronCluster cluster, final DirectBuffer buffer, final int length,
                                      final long giveUpWallMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() <= giveUpWallMs) {
            if (cluster.offer(buffer, 0, length) > 0) {
                return;
            }
            cluster.pollEgress();
            idle.idle();
        }
        throw new IllegalStateException("CoreOrderDump: failed to offer a snapshot request before the deadline");
    }

    /**
     * Collects the pages of one dump; decoupled from Aeron so a test drives it with hand-built SBE egress. A page is
     * open from {@link #nextPage()} until the terminator or a reject of its correlation id; rows of another
     * correlation id (another client's snapshot, an earlier page) are ignored.
     */
    static final class OrderCollector implements EgressListener {

        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final OrderSnapshotBatchDecoder batchDec = new OrderSnapshotBatchDecoder();
        private final OrderSnapshotEndDecoder endDec = new OrderSnapshotEndDecoder();
        private final OrderRejectDecoder rejectDec = new OrderRejectDecoder();

        private final List<String> rows = new ArrayList<>();
        private long corr;
        private boolean open;
        private boolean finished;
        private long fromOrderId;
        /** The open page's row count and its last order id (fromOrderId before its first row). */
        private int pageRows;
        private long pageLast;
        private int pages;
        private long asOfLogPosition;
        private String refusal;

        /** Opens the next page and answers its correlation id. */
        long nextPage() {
            if (open || finished) {
                throw new IllegalStateException("CoreOrderDump: a page is open or the dump is finished");
            }
            corr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
            open = true;
            pageRows = 0;
            pageLast = fromOrderId;
            return corr;
        }

        long fromOrderId() {
            return fromOrderId;
        }

        boolean pageOpen() {
            return open;
        }

        boolean done() {
            return finished || refusal != null;
        }

        String refusal() {
            return refusal;
        }

        String progress() {
            return "(pages=" + pages + " orders=" + rows.size() + " open=" + open + ")";
        }

        @Override
        public void onMessage(final long clusterSessionId, final long timestamp, final DirectBuffer buffer,
                              final int offset, final int length, final Header aeronHeader) {
            if (!open || length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case OrderSnapshotBatchDecoder.TEMPLATE_ID: {
                    batchDec.wrapAndApplyHeader(buffer, offset, header);
                    if (batchDec.correlationId() != corr) {
                        return;
                    }
                    for (final OrderSnapshotBatchDecoder.OrdersDecoder o : batchDec.orders()) {
                        // a page's rows are the orders after the cursor, strictly ascending: a row at or below the
                        // last one is a batch delivered twice or out of its window, never an order to count again
                        if (o.orderId() <= pageLast) {
                            refusePage("order " + o.orderId() + " follows order " + pageLast + " on the page after "
                                    + fromOrderId + " (rows not strictly ascending after the cursor)");
                            return;
                        }
                        pageLast = o.orderId();
                        pageRows++;
                        final String row = row(o);
                        if (row == null) {
                            return; // refusal set
                        }
                        rows.add(row);
                    }
                    break;
                }
                case OrderSnapshotEndDecoder.TEMPLATE_ID: {
                    endDec.wrapAndApplyHeader(buffer, offset, header);
                    if (endDec.correlationId() != corr) {
                        return;
                    }
                    open = false;
                    pages++;
                    asOfLogPosition = endDec.asOfLogPosition();
                    final long next = endDec.nextOrderId();
                    // the core may drop a queued batch and still deliver the End (its egress frees space by
                    // dropping): the End's count and cursor are checked against the rows that arrived
                    if (endDec.entryCount() != pageRows) {
                        refusePage("the core counted " + endDec.entryCount() + " orders on the page after " + fromOrderId
                                + ", " + pageRows + " arrived");
                        return;
                    }
                    if (next != 0 && next != pageLast) {
                        refusePage("the page after " + fromOrderId + " ends at order " + pageLast
                                + ", the core's cursor names " + next);
                        return;
                    }
                    if (next == 0) {
                        finished = true;
                    } else if (next <= fromOrderId || pages >= MAX_PAGES) {
                        refusal = "the core's paging cursor did not advance (from " + fromOrderId + " to " + next
                                + " after " + pages + " pages): refusing a dump that may not end";
                    } else {
                        fromOrderId = next;
                    }
                    break;
                }
                case OrderRejectDecoder.TEMPLATE_ID: {
                    rejectDec.wrapAndApplyHeader(buffer, offset, header);
                    if (rejectDec.correlationId() != corr) {
                        return;
                    }
                    open = false;
                    refusal = "the core refused the order snapshot: reason " + rejectDec.reason() + " (an ADMIN key"
                            + " reads every user's orders)";
                    break;
                }
                default:
                    break;
            }
        }

        private String row(final OrderSnapshotBatchDecoder.OrdersDecoder o) {
            final String status;
            final String side;
            final String type;
            final String tif;
            try {
                // a generated enum's get() throws on a value outside the schema and answers NULL_VAL for the null value
                status = o.status().name();
                side = o.side().name();
                type = o.orderType().name();
                tif = o.timeInForce().name();
            } catch (final IllegalArgumentException unknown) {
                return refuseRow(o.orderId(), unknown.getMessage());
            }
            for (final String v : new String[] {status, side, type, tif}) {
                if ("NULL_VAL".equals(v)) {
                    return refuseRow(o.orderId(), "status " + status + ", side " + side + ", type " + type + ", tif " + tif);
                }
            }
            return "{\"order\":" + o.orderId() + ",\"user\":" + o.userId() + ",\"market\":" + o.marketId()
                    + ",\"status\":\"" + status + "\",\"side\":\"" + side + "\",\"type\":\"" + type
                    + "\",\"tif\":\"" + tif + "\",\"price\":" + o.price() + ",\"quantity\":" + o.quantity()
                    + ",\"filled\":" + o.filledQty() + ",\"remaining\":" + o.remainingQty()
                    + ",\"stop_price\":" + o.stopPrice() + ",\"display_qty\":" + o.displayQty()
                    + ",\"expires_at_us\":" + o.expiresAtUs() + ",\"hold_asset\":" + o.holdAssetId()
                    + ",\"hold_amount\":" + o.holdAmount() + ",\"me_order_id\":" + o.meOrderId()
                    + ",\"hidden_qty\":" + o.hiddenQty() + ",\"slice_seq\":" + o.sliceSeq()
                    + ",\"budget\":" + o.budget() + "}";
        }

        private void refusePage(final String what) {
            open = false;
            refusal = what + ": refusing a dump that may miss or repeat orders";
        }

        private String refuseRow(final long orderId, final String what) {
            open = false;
            refusal = "order " + orderId + " carries an enum value outside the schema (" + what + "): refusing to name it";
            return null;
        }

        String toJson() {
            if (!finished) {
                throw new IllegalStateException("CoreOrderDump: the dump is not finished");
            }
            return "{\"pages\":" + pages + ",\"count\":" + rows.size() + ",\"asOfLogPosition\":" + asOfLogPosition
                    + ",\"orders\":[" + String.join(",", rows) + "]}";
        }
    }
}
