// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.cluster.auth.ClusterCredentials;
import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.infrastructure.MediaDriverProbe;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CancelOrderEncoder;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.QuarantineOrderEncoder;
import com.openexchange.core.infrastructure.generated.RequestOrderSnapshotEncoder;
import io.aeron.CommonContext;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.PrintStream;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

/**
 * The operator's two quarantine commands, sent with an ADMIN key:
 * <ul>
 *   <li>{@code quarantine-order <orderId>}: the order stays in the book, the core sends nothing more for it and refuses
 *       its owner's cancel and amend; fills still settle and the hold stays locked.</li>
 *   <li>{@code quarantine-exit <userId> <orderId> [<requestIdHigh>:<requestIdLow>]}: cancel the quarantined order at the
 *       matching engine. The hold is released when the engine says the order ended, so the command waits for the order to
 *       leave the book and says whether it did. {@code userId} is the order's owner; the core refuses another one.</li>
 * </ul>
 * The request is printed before it is sent and the core's whole answer after it. When no answer came, it is not known
 * whether the core took the exit: repeat it with the printed request id, which can never act twice.
 *
 * <p>Exit codes: {@code 0} done (quarantined, or the order left the book); {@code 3} no answer; {@code 4} the core refused;
 * {@code 5} the exit was accepted and the order is still in the book after the wait; {@code 64} usage; {@code 78} a refused
 * setting; {@code 1} no active external media driver at {@code AERON_DIR}. The driver, address and credential settings are
 * those of {@link CoreOrderDump}.</p>
 */
public final class CoreQuarantine {

    static final String USAGE_ORDER = "usage: quarantine-order <orderId>";
    static final String USAGE_EXIT = "usage: quarantine-exit <userId> <orderId> [<requestIdHigh>:<requestIdLow>]";

    static final int EXIT_OK = 0;
    static final int EXIT_DRIVER = 1;
    static final int EXIT_NO_ANSWER = 3;
    static final int EXIT_CORE_REFUSED = 4;
    static final int EXIT_STILL_LIVE = 5;
    static final int EXIT_SETTING_REFUSED = com.openexchange.core.config.RetiredSettings.EXIT_CONFIG;

    private static final long ANSWER_TIMEOUT_MS = 30_000;
    private static final long LEAVE_TIMEOUT_MS = 60_000;
    private static final long POLL_EVERY_MS = 500;
    private static final long KEEP_ALIVE_MS = 500;

    private CoreQuarantine() {
    }

    /** One parsed command line; {@code userId} is 0 for quarantine-order. */
    record Request(boolean exit, long userId, long orderId, long requestIdHigh, long requestIdLow) {

        String describe() {
            return exit ? "quarantine-exit user=" + userId + " order=" + orderId + " requestId=" + requestIdHigh + ":" + requestIdLow
                    : "quarantine-order order=" + orderId;
        }
    }

    public static int runOrder(final String[] args) {
        return run(parseOrder(args), USAGE_ORDER);
    }

    public static int runExit(final String[] args) {
        return run(parseExit(args), USAGE_EXIT);
    }

    /** The command line of quarantine-order, or null when it is not one. */
    static Request parseOrder(final String[] args) {
        final long orderId = args.length == 1 ? positive(args[0]) : 0L;
        return orderId == 0 ? null : new Request(false, 0L, orderId, 0L, 0L);
    }

    /** The command line of quarantine-exit, or null when it is not one; without a request id it draws a new one. */
    static Request parseExit(final String[] args) {
        if (args.length < 2 || args.length > 3) {
            return null;
        }
        final long userId = positive(args[0]);
        final long orderId = positive(args[1]);
        if (userId == 0 || orderId == 0) {
            return null;
        }
        if (args.length == 2) {
            final ThreadLocalRandom random = ThreadLocalRandom.current();
            return new Request(true, userId, orderId, random.nextLong(1, Long.MAX_VALUE), random.nextLong(1, Long.MAX_VALUE));
        }
        final String[] id = args[2].split(":", -1);
        final long high = id.length == 2 ? positive(id[0]) : 0L;
        final long low = id.length == 2 ? positive(id[1]) : 0L;
        return high == 0 || low == 0 ? null : new Request(true, userId, orderId, high, low);
    }

    /** A decimal number above zero, or 0 when {@code value} is not one. */
    private static long positive(final String value) {
        if (!value.matches("[0-9]{1,19}")) {
            return 0L;
        }
        try {
            return Long.parseLong(value);
        } catch (final NumberFormatException tooLarge) {
            return 0L;
        }
    }

    private static int run(final Request request, final String usage) {
        if (request == null) {
            System.err.println(usage);
            return BridgeMain.EXIT_USAGE;
        }
        final CoreDumpDriver driverChoice;
        final BridgeConfig config;
        try {
            driverChoice = CoreDumpDriver.fromEnv();
            config = BridgeConfig.fromEnv();
        } catch (final IllegalArgumentException e) {
            System.err.println("CoreQuarantine: refusing to start: " + e.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        return run(request, driverChoice, config, System::getenv, System.out);
    }

    static int run(final Request request, final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env, final PrintStream out) {
        final ClusterCredentials credentials;
        try {
            credentials = com.openexchange.core.auth.CoreAuth.requireCredential(env, ClusterSessionClass.ADMIN);
        } catch (final IllegalStateException refused) {
            System.err.println("CoreQuarantine: refusing to start: " + refused.getMessage());
            return EXIT_SETTING_REFUSED;
        }
        MediaDriver driver = null;
        String aeronDir = driverChoice.aeronDir;
        if (driverChoice.mode == CoreDumpDriver.Mode.EXTERNAL) {
            if (!MediaDriverProbe.active(new File(aeronDir), new CommonContext().driverTimeoutMs())) {
                System.err.println("CoreQuarantine: refusing to start: no active media driver at "
                        + CoreDumpDriver.AERON_DIR_ENV + "=" + aeronDir);
                return EXIT_DRIVER;
            }
        } else {
            driver = MediaDriver.launch(new MediaDriver.Context()
                    .aeronDirectoryName("/dev/shm/aeron-aequarantine-" + ProcessHandle.current().pid())
                    .threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            aeronDir = driver.aeronDirectoryName();
        }
        final Conversation talk = new Conversation(request);
        AeronCluster cluster = null;
        try {
            cluster = AeronCluster.connect(new AeronCluster.Context()
                    .credentialsSupplier(credentials.sessionSupplier())
                    .messageTimeoutNs(java.util.concurrent.TimeUnit.SECONDS.toNanos(8))
                    .aeronDirectoryName(aeronDir)
                    .ingressChannel("aeron:udp?term-length=4m")
                    .ingressEndpoints(CoreFeedClient.ingressEndpoints(config.coreClusterAddresses, config.corePortBase))
                    .egressChannel("aeron:udp?endpoint=" + config.localHost + ":0")
                    .egressListener(talk)
                    .errorHandler(t -> t.printStackTrace(System.err)));
            return converse(cluster, talk, request, out);
        } catch (final io.aeron.exceptions.TimeoutException | IllegalStateException e) {
            System.err.println("CoreQuarantine: lost the core: " + e.getMessage());
            return talk.answer() == null ? noAnswer(request) : EXIT_STILL_LIVE;
        } finally {
            CloseHelper.quietClose(cluster);
            CloseHelper.quietClose(driver);
        }
    }

    private static int converse(final AeronCluster cluster, final Conversation talk, final Request request, final PrintStream out) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        final IdleStrategy idle = new BackoffIdleStrategy();
        out.println("request: " + request.describe());
        final long answerBy = System.currentTimeMillis() + ANSWER_TIMEOUT_MS;
        offer(cluster, buf, talk.encodeCommand(buf), answerBy);
        while (talk.answer() == null) {
            if (System.currentTimeMillis() > answerBy) {
                return noAnswer(request);
            }
            idle.idle(cluster.pollEgress());
        }
        out.println("answer: " + talk.answer());
        if (!talk.accepted()) {
            return EXIT_CORE_REFUSED;
        }
        if (!request.exit()) {
            return EXIT_OK;
        }
        final long leaveByMs = System.currentTimeMillis() + LEAVE_TIMEOUT_MS;
        long nextPollWallMs = 0L;
        long nextKeepAliveWallMs = 0L;
        while (!talk.left()) {
            final long wallMs = System.currentTimeMillis();
            if (wallMs > leaveByMs) {
                out.println("order " + request.orderId() + " is STILL in the book after " + LEAVE_TIMEOUT_MS / 1_000
                        + " s: its hold is locked until the matching engine answers. If the engine refused the cancel, send"
                        + " quarantine-exit again without a request id");
                return EXIT_STILL_LIVE;
            }
            if (wallMs >= nextPollWallMs) {
                nextPollWallMs = wallMs + POLL_EVERY_MS;
                offer(cluster, buf, talk.encodeLookup(buf), leaveByMs);
            }
            if (wallMs >= nextKeepAliveWallMs) {
                nextKeepAliveWallMs = wallMs + KEEP_ALIVE_MS;
                cluster.sendKeepAlive();
            }
            idle.idle(cluster.pollEgress());
        }
        out.println("order " + request.orderId() + " left the book: its hold is released");
        return EXIT_OK;
    }

    private static int noAnswer(final Request request) {
        System.err.println("CoreQuarantine: no answer: it is NOT KNOWN whether the core took it. Repeat it"
                + (request.exit() ? " with the same request id " + request.requestIdHigh() + ":" + request.requestIdLow() : ""));
        return EXIT_NO_ANSWER;
    }

    private static void offer(final AeronCluster cluster, final DirectBuffer buffer, final int length, final long giveUpWallMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        while (System.currentTimeMillis() <= giveUpWallMs) {
            if (cluster.offer(buffer, 0, length) > 0) {
                return;
            }
            cluster.pollEgress();
            idle.idle();
        }
        throw new IllegalStateException("could not send to the core cluster before the deadline");
    }

    /**
     * The frames of one command, decoupled from Aeron so a test drives it with hand-built SBE egress: the command, its
     * answer, and for an exit the look-ups that say when the order left the book. Frames of another correlation id are
     * ignored.
     */
    static final class Conversation implements EgressListener {

        private final Request request;
        private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final OrderAckDecoder orderAck = new OrderAckDecoder();
        private final OrderRejectDecoder reject = new OrderRejectDecoder();
        private final OrderSnapshotBatchDecoder batch = new OrderSnapshotBatchDecoder();
        private final OrderSnapshotEndDecoder end = new OrderSnapshotEndDecoder();
        private final long commandCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);

        private String answer;
        private boolean accepted;
        private long lookupCorr;
        private int lookupRows;
        private boolean lookupSawOrder;
        private boolean left;

        Conversation(final Request request) {
            this.request = request;
        }

        String answer() {
            return answer;
        }

        boolean accepted() {
            return accepted;
        }

        boolean left() {
            return left;
        }

        int encodeCommand(final MutableDirectBuffer buf) {
            if (!request.exit()) {
                final QuarantineOrderEncoder q = new QuarantineOrderEncoder();
                q.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(commandCorr).orderId(request.orderId());
                return MessageHeaderEncoder.ENCODED_LENGTH + q.encodedLength();
            }
            final CancelOrderEncoder c = new CancelOrderEncoder();
            c.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(commandCorr).userId(request.userId()).orderId(request.orderId())
                    .requestIdHigh(request.requestIdHigh()).requestIdLow(request.requestIdLow())
                    .origClientOrderIdHigh(0L).origClientOrderIdLow(0L);
            return MessageHeaderEncoder.ENCODED_LENGTH + c.encodedLength();
        }

        /** The owner's orders from this one on: a live order is the first row. Replaces an unanswered look-up. */
        int encodeLookup(final MutableDirectBuffer buf) {
            lookupCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
            lookupRows = 0;
            lookupSawOrder = false;
            final RequestOrderSnapshotEncoder r = new RequestOrderSnapshotEncoder();
            r.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(lookupCorr).userId(request.userId())
                    .fromOrderId(request.orderId() - 1);
            return MessageHeaderEncoder.ENCODED_LENGTH + r.encodedLength();
        }

        @Override
        public void onMessage(final long clusterSessionId, final long timestamp, final DirectBuffer buffer, final int offset,
                              final int length, final Header aeronHeader) {
            if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
                return;
            }
            header.wrap(buffer, offset);
            switch (header.templateId()) {
                case AdminAckDecoder.TEMPLATE_ID:
                    adminAck.wrapAndApplyHeader(buffer, offset, header);
                    if (!request.exit() && adminAck.correlationId() == commandCorr) {
                        final int result = adminAck.resultRaw();
                        accepted = result == AdminResult.ACCEPTED.value() || result == AdminResult.DUPLICATE.value();
                        answer = "result=" + adminResult(result) + " reason=" + reason(adminAck.reason());
                    }
                    break;
                case OrderAckDecoder.TEMPLATE_ID:
                    orderAck.wrapAndApplyHeader(buffer, offset, header);
                    if (request.exit() && orderAck.correlationId() == commandCorr) {
                        accepted = true;
                        answer = "accepted duplicate=" + (orderAck.duplicate() == BoolFlag.TRUE) + " market=" + orderAck.marketId()
                                + " filled=" + orderAck.filledQty() + " remaining=" + orderAck.remainingQty()
                                + " holdAsset=" + orderAck.holdAssetId() + " holdAmount=" + orderAck.holdAmount()
                                + " eventSeq=" + orderAck.eventSeq() + " atUs=" + orderAck.acceptedAtUs();
                    }
                    break;
                case OrderRejectDecoder.TEMPLATE_ID:
                    reject.wrapAndApplyHeader(buffer, offset, header);
                    if (reject.correlationId() == commandCorr) {
                        accepted = false;
                        answer = "refused reason=" + reason(reject.reasonRaw()) + " detail=" + reject.detail()
                                + " atUs=" + reject.rejectedAtUs();
                    }
                    break;
                case OrderSnapshotBatchDecoder.TEMPLATE_ID:
                    batch.wrapAndApplyHeader(buffer, offset, header);
                    if (lookupCorr != 0 && batch.correlationId() == lookupCorr) {
                        for (final OrderSnapshotBatchDecoder.OrdersDecoder o : batch.orders()) {
                            lookupRows++;
                            lookupSawOrder |= o.orderId() == request.orderId();
                        }
                    }
                    break;
                case OrderSnapshotEndDecoder.TEMPLATE_ID:
                    end.wrapAndApplyHeader(buffer, offset, header);
                    // the core may drop a queued batch and still deliver the End: only a complete page proves absence
                    if (lookupCorr != 0 && end.correlationId() == lookupCorr && end.entryCount() == lookupRows && !lookupSawOrder) {
                        left = true;
                    }
                    break;
                default:
                    break;
            }
        }

        private static String adminResult(final int raw) {
            for (final AdminResult r : AdminResult.values()) {
                if (r != AdminResult.NULL_VAL && r.value() == raw) {
                    return r.name();
                }
            }
            return "UNKNOWN_" + raw;
        }

        private static String reason(final int raw) {
            for (final CoreRejectReason r : CoreRejectReason.values()) {
                if (r != CoreRejectReason.NULL_VAL && r.value() == raw) {
                    return r.name();
                }
            }
            return "UNKNOWN_" + raw;
        }
    }
}
