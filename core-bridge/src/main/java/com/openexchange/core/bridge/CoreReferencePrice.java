// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.cluster.auth.ClusterSessionClass;
import com.openexchange.core.infrastructure.generated.AdminAckDecoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectDecoder;
import com.openexchange.core.infrastructure.generated.ReferenceMode;
import com.openexchange.core.infrastructure.generated.ReferencePriceAckDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceConfigSetEncoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceState;
import com.openexchange.core.infrastructure.generated.ReferencePricesEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import io.aeron.cluster.client.EgressListener;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.PrintStream;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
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
 * The outside price of one market from the command line. {@code reference-config} sends the market's settings with an
 * ADMIN key; {@code reference-price} registers with a PRICE key and sends one test price, made now, or {@code none}.
 *
 * <p>The request is printed before it is sent and the core's whole answer after it. The core stores and shows such a price
 * ({@code core_market_reference_*} on a member's metrics page); it decides nothing with it.</p>
 *
 * <p>Exit codes: {@code 0} the core took it; {@code 3} no answer; {@code 4} the core refused, by name; {@code 64} usage;
 * {@code 78} a refused setting; {@code 1} no active external media driver at {@code AERON_DIR}. The settings are those of
 * {@link CoreOrderDump}.</p>
 */
public final class CoreReferencePrice {

    static final String USAGE_CONFIG = "usage: reference-config <marketId> <configVersion> off"
            + " | reference-config <marketId> <configVersion> record <sourceId> <maxAgeUs> <stepBps> <stepConfirm> <maxSkewUs>";
    static final String USAGE_PRICE = "usage: reference-price <marketId> <sourceId> <price>|none";

    private static final String TOOL = "CoreReferencePrice";
    private static final int PRICE_DECIMALS = 8;
    private static final long KEEP_ALIVE_MS = 500;
    private static final long ANSWER_MS = 30_000;

    /** One parsed command line. */
    sealed interface Request permits Config, Price {
        String describe();
    }

    /** {@code sourceId} 0 and every number 0 = the market is switched off. */
    record Config(int marketId, long configVersion, boolean record, int sourceId, long maxAgeUs, int stepBps, int stepConfirm,
                  long maxSkewUs) implements Request {
        @Override
        public String describe() {
            return "reference-config market=" + marketId + " configVersion=" + configVersion + (record ? " mode=RECORD sourceId="
                    + sourceId + " maxAgeUs=" + maxAgeUs + " stepBps=" + stepBps + " stepConfirm=" + stepConfirm + " maxSkewUs="
                    + maxSkewUs : " mode=OFF");
        }
    }

    /** {@code units} in 8 decimals, 0 = the price service has no price. */
    record Price(int marketId, int sourceId, long units) implements Request {
        @Override
        public String describe() {
            return "reference-price market=" + marketId + " sourceId=" + sourceId + (units == 0 ? " state=NONE"
                    : " state=LIVE price=" + BigDecimal.valueOf(units, PRICE_DECIMALS).toPlainString());
        }
    }

    private CoreReferencePrice() {
    }

    public static int runConfig(final String[] args) {
        return run(parseConfig(args), USAGE_CONFIG);
    }

    public static int runPrice(final String[] args) {
        return run(parsePrice(args), USAGE_PRICE);
    }

    /** The settings, or null for another command line. Only the shape is judged here; the bounds are the core's. */
    static Config parseConfig(final String[] args) {
        if (args.length < 3) {
            return null;
        }
        final int marketId = positiveInt(args[0]);
        final long version = positive(args[1]);
        // the wire's highest value is its "no value"
        if (marketId == 0 || version == 0 || version > ReferencePriceConfigSetEncoder.configVersionMaxValue()) {
            return null;
        }
        if (args.length == 3 && "off".equals(args[2])) {
            return new Config(marketId, version, false, 0, 0, 0, 0, 0);
        }
        if (args.length != 8 || !"record".equals(args[2])) {
            return null;
        }
        final int sourceId = positiveInt(args[3]);
        final long maxAgeUs = positive(args[4]);
        final int stepBps = positiveInt(args[5]);
        final int stepConfirm = positiveInt(args[6]);
        final long maxSkewUs = positive(args[7]);
        if (sourceId == 0 || maxAgeUs == 0 || stepBps == 0 || stepConfirm == 0 || (maxSkewUs == 0 && !"0".equals(args[7]))) {
            return null;
        }
        return new Config(marketId, version, true, sourceId, maxAgeUs, stepBps, stepConfirm, maxSkewUs);
    }

    static Price parsePrice(final String[] args) {
        if (args.length != 3) {
            return null;
        }
        final int marketId = positiveInt(args[0]);
        final int sourceId = positiveInt(args[1]);
        final long units = "none".equals(args[2]) ? 0L : units(args[2]);
        return marketId == 0 || sourceId == 0 || units < 0 ? null : new Price(marketId, sourceId, units);
    }

    private static int positiveInt(final String value) {
        final long v = positive(value);
        return v > Integer.MAX_VALUE ? 0 : (int) v;
    }

    /** A decimal price above 0 with at most 8 decimals in units, or -1. */
    private static long units(final String value) {
        if (!value.matches("[0-9]{1,11}(\\.[0-9]{1,8})?")) {
            return -1L;
        }
        try {
            final long units = new BigDecimal(value).movePointRight(PRICE_DECIMALS).longValueExact();
            return units == 0 ? -1L : units;
        } catch (final ArithmeticException tooLarge) {
            return -1L;
        }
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
        return AdminSession.run(TOOL, request instanceof Price ? ClusterSessionClass.PRICE : ClusterSessionClass.ADMIN,
                "aeron-aereferenceprice", driverChoice, config, env, talk, link -> converse(link, talk, ANSWER_MS, out),
                CoreReferencePrice::noAnswer);
    }

    static int converse(final AdminSession.Link link, final Conversation talk, final long answerMs, final PrintStream out) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[256]);
        out.println("request: " + talk.request.describe());
        if (talk.request instanceof Price) { // a price sender registers first
            if (!ask(link, buf, talk.encodeRegister(buf), talk, answerMs)) {
                return noAnswer();
            }
            if (!talk.accepted) {
                out.println("register: " + talk.answer);
                return EXIT_CORE_REFUSED;
            }
        }
        if (!ask(link, buf, talk.encodeCommand(buf), talk, answerMs)) {
            return noAnswer();
        }
        out.println("answer: " + talk.answer);
        return talk.accepted ? EXIT_OK : EXIT_CORE_REFUSED;
    }

    /** Sends one frame and waits for its answer; false when none came. */
    private static boolean ask(final AdminSession.Link link, final UnsafeBuffer buf, final int length, final Conversation talk,
                               final long answerMs) {
        final IdleStrategy idle = new BackoffIdleStrategy();
        final long answerBy = System.currentTimeMillis() + answerMs;
        long nextKeepAliveWallMs = 0L;
        offer(link, buf, length, answerBy);
        while (talk.answer == null) {
            final long wallMs = System.currentTimeMillis();
            if (wallMs > answerBy) {
                return false;
            }
            if (wallMs >= nextKeepAliveWallMs) {
                nextKeepAliveWallMs = wallMs + KEEP_ALIVE_MS;
                link.keepAlive();
            }
            idle.idle(link.poll());
        }
        return true;
    }

    private static int noAnswer() {
        System.err.println(TOOL + ": no answer: it is NOT KNOWN whether the core took it. Repeat it: the same settings are"
                + " answered DUPLICATE, a price is made anew");
        return EXIT_NO_ANSWER;
    }

    /**
     * The frames of one command, decoupled from Aeron so a test drives it with hand-built SBE egress. Each frame has a
     * correlation id of its own; an answer to another id is ignored.
     */
    static final class Conversation implements EgressListener {

        private final Request request;
        private final MessageHeaderEncoder headerEnc = new MessageHeaderEncoder();
        private final MessageHeaderDecoder header = new MessageHeaderDecoder();
        private final AdminAckDecoder adminAck = new AdminAckDecoder();
        private final OrderRejectDecoder reject = new OrderRejectDecoder();
        private final ReferencePriceAckDecoder priceAck = new ReferencePriceAckDecoder();
        private long corr = ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE - 2);

        private String answer;
        private boolean accepted;

        Conversation(final Request request) {
            this.request = request;
        }

        private long nextCorr() {
            answer = null;
            accepted = false;
            return ++corr;
        }

        int encodeRegister(final MutableDirectBuffer buf) {
            final RegisterSessionEncoder r = new RegisterSessionEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(nextCorr()).sessionClass(SessionClass.PRICE).readerKind((short) 0).resumable(BoolFlag.TRUE)
                    .identity(0).sourceEpoch(0);
            r.channels().clear();
            return MessageHeaderEncoder.ENCODED_LENGTH + r.encodedLength();
        }

        int encodeCommand(final MutableDirectBuffer buf) {
            if (request instanceof Config c) {
                final ReferencePriceConfigSetEncoder e = new ReferencePriceConfigSetEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                        .correlationId(nextCorr()).configVersion(c.configVersion()).marketId(c.marketId())
                        .mode(c.record() ? ReferenceMode.RECORD : ReferenceMode.OFF).sourceId(c.sourceId())
                        .maxAgeUs(c.maxAgeUs()).stepBps(c.stepBps()).stepConfirm(c.stepConfirm()).maxSkewUs(c.maxSkewUs())
                        .collarBps(0).required(BoolFlag.FALSE).haltBps(0).haltTrades(0);
                return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
            }
            final Price p = (Price) request;
            final ReferencePricesEncoder e = new ReferencePricesEncoder().wrapAndApplyHeader(buf, 0, headerEnc)
                    .correlationId(nextCorr()).senderSeq(1);
            e.pricesCount(1).next().marketId(p.marketId()).sourceId(p.sourceId())
                    .state(p.units() == 0 ? ReferencePriceState.NONE : ReferencePriceState.LIVE)
                    .sources((short) (p.units() == 0 ? 0 : 1)).price(p.units())
                    .priceTimeUs(ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now())).ageUs(0);
            return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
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
                    if (adminAck.correlationId() == corr) {
                        final int result = adminAck.resultRaw();
                        accepted = result == AdminResult.ACCEPTED.value() || result == AdminResult.DUPLICATE.value();
                        answer = "result=" + adminResult(result) + " reason=" + reason(adminAck.reason())
                                + " refTemplateId=" + adminAck.refTemplateId() + " configVersion=" + adminAck.configVersion();
                    }
                    break;
                case OrderRejectDecoder.TEMPLATE_ID:
                    reject.wrapAndApplyHeader(buffer, offset, header);
                    if (reject.correlationId() == corr) {
                        accepted = false;
                        answer = "refused reason=" + reason(reject.reasonRaw()) + " refTemplateId=" + reject.refTemplateId();
                    }
                    break;
                case ReferencePriceAckDecoder.TEMPLATE_ID:
                    priceAck.wrapAndApplyHeader(buffer, offset, header);
                    if (priceAck.correlationId() == corr) {
                        accepted = priceAck.accepted() == 1 && priceAck.refused() == 0;
                        answer = "accepted=" + priceAck.accepted() + " refused=" + priceAck.refused() + " reason="
                                + priceAck.firstReason();
                    }
                    break;
                default:
                    break;
            }
        }
    }
}
