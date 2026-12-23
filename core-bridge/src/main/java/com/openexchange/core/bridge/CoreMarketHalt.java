// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.BreakerAction;
import com.openexchange.core.infrastructure.generated.CircuitBreakerEncoder;
import com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.RequestCoreConfigEncoder;
import io.aeron.cluster.client.EgressListener;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.PrintStream;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

import static com.openexchange.core.bridge.AdminSession.EXIT_CORE_REFUSED;
import static com.openexchange.core.bridge.AdminSession.EXIT_NO_ANSWER;
import static com.openexchange.core.bridge.AdminSession.EXIT_OK;
import static com.openexchange.core.bridge.AdminSession.adminResult;
import static com.openexchange.core.bridge.AdminSession.offer;
import static com.openexchange.core.bridge.AdminSession.positive;
import static com.openexchange.core.bridge.AdminSession.reason;

/**
 * The operator's halt of one market, sent with an ADMIN key: {@code market-halt <marketId>} trips the market's circuit
 * breaker and {@code market-reopen <marketId>} resets it.
 *
 * <p>The request is printed before it is sent and the core's whole answer after it. An accepted command, and one that
 * found the market in that state already, is followed by a read of the core's config report through the same session; the
 * log orders it behind the command, and only when it shows the breaker as asked does the command say it is done. A reopen
 * also prints the gates: a market whose gate is closed takes no orders although its breaker is reset.</p>
 *
 * <p>Exit codes: {@code 0} done, read back from the core; {@code 3} no answer; {@code 4} the core refused; {@code 5} the
 * core took the command and the read-back says otherwise or did not come; {@code 64} usage; {@code 78} a refused setting;
 * {@code 1} no active external media driver at {@code AERON_DIR}. The settings are those of {@link CoreOrderDump}.</p>
 */
public final class CoreMarketHalt {

    static final String USAGE_HALT = "usage: market-halt <marketId>";
    static final String USAGE_REOPEN = "usage: market-reopen <marketId>";

    static final int EXIT_NOT_CONFIRMED = 5;

    private static final String TOOL = "CoreMarketHalt";
    /** CircuitBreaker.reason: 0 MANUAL, 1 AUTO (reserved). */
    private static final short REASON_MANUAL = 0;
    private static final long KEEP_ALIVE_MS = 500;

    /** How long to wait for the answer, for the read-back, and before the read is sent again. */
    record Waits(long answerMs, long readBackMs, long readAgainMs) {
        static final Waits REAL = new Waits(30_000, 30_000, 2_000);
    }

    /** One parsed command line. */
    record Request(boolean halt, int marketId) {

        String describe() {
            return (halt ? "market-halt" : "market-reopen") + " market=" + marketId + " circuitBreaker="
                    + (halt ? "TRIP" : "RESET") + " reason=MANUAL";
        }
    }

    private CoreMarketHalt() {
    }

    public static int runHalt(final String[] args) {
        return run(parse(true, args), USAGE_HALT);
    }

    public static int runReopen(final String[] args) {
        return run(parse(false, args), USAGE_REOPEN);
    }

    /** The command line of one of the two commands, or null when it is not one. */
    static Request parse(final boolean halt, final String[] args) {
        final long marketId = args.length == 1 ? positive(args[0]) : 0L;
        return marketId == 0 || marketId > Integer.MAX_VALUE ? null : new Request(halt, (int) marketId);
    }

    private static int run(final Request request, final String usage) {
        if (request == null) {
            System.err.println(usage);
            return BridgeMain.EXIT_USAGE;
        }
        return AdminSession.fromEnv(TOOL, (driverChoice, config) -> run(request, driverChoice, config, System::getenv, System.out));
    }

    static int run(final Request request, final CoreDumpDriver driverChoice, final BridgeConfig config,
                   final Function<String, String> env, final PrintStream out) {
        final Conversation talk = new Conversation(request);
        return AdminSession.run(TOOL, "aeron-aemarkethalt", driverChoice, config, env, talk,
                link -> converse(link, talk, Waits.REAL, out),
                () -> lost(talk, out));
    }

    static int lost(final Conversation talk, final PrintStream out) {
        if (talk.answer == null) {
            return noAnswer();
        }
        return talk.accepted ? notConfirmed(talk.request, "the core was lost before the read-back", out) : EXIT_CORE_REFUSED;
    }

    static int converse(final AdminSession.Link link, final Conversation talk, final Waits waits, final PrintStream out) {
        final Request request = talk.request;
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        final IdleStrategy idle = new BackoffIdleStrategy();
        out.println("request: " + request.describe());
        final long answerBy = System.currentTimeMillis() + waits.answerMs();
        long nextKeepAliveWallMs = 0L;
        offer(link, buf, talk.encodeCommand(buf), answerBy);
        while (talk.answer == null) {
            final long wallMs = System.currentTimeMillis();
            if (wallMs > answerBy) {
                return noAnswer();
            }
            if (wallMs >= nextKeepAliveWallMs) {
                nextKeepAliveWallMs = wallMs + KEEP_ALIVE_MS;
                link.keepAlive();
            }
            idle.idle(link.poll());
        }
        out.println("answer: " + talk.answer);
        if (!talk.accepted) {
            return EXIT_CORE_REFUSED;
        }
        final long readBy = System.currentTimeMillis() + waits.readBackMs();
        long nextReadWallMs = 0L;
        while (talk.readBack == null) {
            final long wallMs = System.currentTimeMillis();
            if (wallMs > readBy) {
                return notConfirmed(request, "no config report within " + waits.readBackMs() + " ms", out);
            }
            if (wallMs >= nextReadWallMs) {
                nextReadWallMs = wallMs + waits.readAgainMs();
                offer(link, buf, talk.encodeRead(buf), readBy);
            }
            if (wallMs >= nextKeepAliveWallMs) {
                nextKeepAliveWallMs = wallMs + KEEP_ALIVE_MS;
                link.keepAlive();
            }
            idle.idle(link.poll());
        }
        out.println("read back: " + talk.readBack);
        if (!talk.confirmed) {
            return notConfirmed(request, "the core does not report the breaker as asked", out);
        }
        final String state = request.halt() ? "halted" : "open";
        out.println("done: market " + request.marketId() + (talk.duplicate ? " was already " : " is ") + state
                + (request.halt() ? "" : " (circuit breaker reset)"));
        if (!request.halt()) {
            out.println("gate: " + talk.gates);
            if (!talk.gatesOpen) {
                out.println("market " + request.marketId() + " still takes NO orders: a gate is closed");
            }
        }
        return EXIT_OK;
    }

    private static int noAnswer() {
        System.err.println(TOOL + ": no answer: it is NOT KNOWN whether the core took it. Repeat it: a repeat changes"
                + " nothing when the first one was applied");
        return EXIT_NO_ANSWER;
    }

    private static int notConfirmed(final Request request, final String why, final PrintStream out) {
        out.println("NOT CONFIRMED: " + why + ": do not take market " + request.marketId() + " as "
                + (request.halt() ? "halted" : "open"));
        return EXIT_NOT_CONFIRMED;
    }

    /**
     * The frames of one command, decoupled from Aeron so a test drives it with hand-built SBE egress: the command, its
     * answer, and the config report that says what the breaker is. Frames of another correlation id are ignored.
     */
    static final class Conversation implements EgressListener {

        private final Request request;
        private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final OrderRejectDecoder reject = new OrderRejectDecoder();
        private final CoreConfigReportDecoder report = new CoreConfigReportDecoder();
        private final long commandCorr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
        /** One id for every repeat of the read: each is behind the command in the log, so any answer to it counts. */
        private final long readCorr = commandCorr ^ 1L;

        private String answer;
        private boolean accepted;
        private boolean duplicate;
        private String readBack;
        private boolean confirmed;
        private String gates;
        private boolean gatesOpen;

        Conversation(final Request request) {
            this.request = request;
        }

        int encodeCommand(final MutableDirectBuffer buf) {
            final CircuitBreakerEncoder c = new CircuitBreakerEncoder();
            c.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(commandCorr).marketId(request.marketId())
                    .action(request.halt() ? BreakerAction.TRIP : BreakerAction.RESET).reason(REASON_MANUAL);
            return MessageHeaderEncoder.ENCODED_LENGTH + c.encodedLength();
        }

        int encodeRead(final MutableDirectBuffer buf) {
            final RequestCoreConfigEncoder r = new RequestCoreConfigEncoder();
            r.wrapAndApplyHeader(buf, 0, headerEnc).correlationId(readCorr);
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
                    if (adminAck.correlationId() == commandCorr) {
                        final int result = adminAck.resultRaw();
                        duplicate = result == AdminResult.DUPLICATE.value();
                        accepted = duplicate || result == AdminResult.ACCEPTED.value();
                        answer = "result=" + adminResult(result) + " reason=" + reason(adminAck.reason())
                                + " refTemplateId=" + adminAck.refTemplateId() + " configVersion=" + adminAck.configVersion();
                    }
                    break;
                case OrderRejectDecoder.TEMPLATE_ID:
                    reject.wrapAndApplyHeader(buffer, offset, header);
                    if (reject.correlationId() == commandCorr) {
                        accepted = false;
                        answer = refusal();
                    } else if (reject.correlationId() == readCorr && readBack == null) {
                        readBack = refusal();
                    }
                    break;
                case CoreConfigReportDecoder.TEMPLATE_ID:
                    report.wrapAndApplyHeader(buffer, offset, header);
                    if (report.correlationId() == readCorr && readBack == null) {
                        onReport();
                    }
                    break;
                default:
                    break;
            }
        }

        private String refusal() {
            return "refused reason=" + reason(reject.reasonRaw()) + " refTemplateId=" + reject.refTemplateId()
                    + " detail=" + reject.detail() + " atUs=" + reject.rejectedAtUs();
        }

        private void onReport() {
            final long logPosition = report.asOfLogPosition();
            final int globalState = report.gateStateRaw();
            final String global = gate(globalState) + " reasons=" + report.gateReasons();
            readBack = "market=" + request.marketId() + " is not in the config report, logPosition=" + logPosition;
            for (final CoreConfigReportDecoder.MarketsDecoder m : report.markets()) {
                if (m.marketId() != request.marketId()) {
                    continue;
                }
                final int breaker = m.circuitBreakerRaw();
                final int state = m.gateStateRaw();
                confirmed = breaker == (request.halt() ? BoolFlag.TRUE : BoolFlag.FALSE).value();
                gates = "market=" + gate(state) + " reasons=" + m.gateReasons() + " global=" + global;
                gatesOpen = state == GateState.OPEN.value() && globalState == GateState.OPEN.value();
                readBack = "market=" + request.marketId() + " symbol=" + m.symbol() + " circuitBreaker=" + breaker(breaker)
                        + " logPosition=" + logPosition;
            }
        }

        private static String breaker(final int raw) {
            return raw == BoolFlag.TRUE.value() ? "TRIPPED" : raw == BoolFlag.FALSE.value() ? "RESET" : "UNKNOWN_" + raw;
        }

        private static String gate(final int raw) {
            return raw == GateState.OPEN.value() ? "OPEN" : raw == GateState.SUSPENDED.value() ? "SUSPENDED" : "UNKNOWN_" + raw;
        }
    }
}
