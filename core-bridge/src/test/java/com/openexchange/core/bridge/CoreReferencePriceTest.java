// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.AdminAckEncoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectEncoder;
import com.openexchange.core.infrastructure.generated.ReferenceMode;
import com.openexchange.core.infrastructure.generated.ReferencePriceAckEncoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceConfigSetDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceRefusal;
import com.openexchange.core.infrastructure.generated.ReferencePriceState;
import com.openexchange.core.infrastructure.generated.ReferencePricesDecoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The reference price commands: their arguments, the frames they send, and what they make of each answer. */
public class CoreReferencePriceTest {

    /** A core that answers each frame at once, as scripted; an answer to another command comes first. */
    private static final class ScriptedCore implements AdminSession.Link {
        final CoreReferencePrice.Conversation talk;
        final MessageHeaderEncoder header = new MessageHeaderEncoder();
        final MessageHeaderDecoder headerDec = new MessageHeaderDecoder();
        final UnsafeBuffer in = new UnsafeBuffer(new byte[1024]);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final List<Integer> templates = new ArrayList<>();
        AdminResult register = AdminResult.ACCEPTED;
        AdminResult config = AdminResult.ACCEPTED;               // null: no answer
        ReferencePriceRefusal price = ReferencePriceRefusal.NONE; // null: an OrderReject
        UnsafeBuffer last;

        ScriptedCore(final CoreReferencePrice.Request request) {
            talk = new CoreReferencePrice.Conversation(request);
        }

        int run() {
            return CoreReferencePrice.converse(this, talk, 100, new PrintStream(out, true, StandardCharsets.UTF_8));
        }

        String text() {
            return out.toString(StandardCharsets.UTF_8).replace(System.lineSeparator(), "\n");
        }

        @Override
        public boolean offer(final DirectBuffer buffer, final int length) {
            assertTrue("the request is printed before it is sent", text().startsWith("request: "));
            last = new UnsafeBuffer(new byte[length]);
            last.putBytes(0, buffer, 0, length);
            headerDec.wrap(last, 0);
            templates.add(headerDec.templateId());
            switch (headerDec.templateId()) {
                case RegisterSessionDecoder.TEMPLATE_ID -> {
                    final RegisterSessionDecoder r = new RegisterSessionDecoder().wrapAndApplyHeader(last, 0, headerDec);
                    assertEquals(SessionClass.PRICE, r.sessionClass());
                    assertEquals("a session that may not resume is closed", BoolFlag.TRUE, r.resumable());
                    ack(r.correlationId(), 80, register);
                }
                case ReferencePriceConfigSetDecoder.TEMPLATE_ID -> {
                    final long corr = new ReferencePriceConfigSetDecoder().wrapAndApplyHeader(last, 0, headerDec).correlationId();
                    ack(corr + 7, 82, config == AdminResult.REJECTED ? AdminResult.ACCEPTED : AdminResult.REJECTED);
                    if (config != null) {
                        ack(corr, 82, config);
                    }
                }
                default -> {
                    final long corr = new ReferencePricesDecoder().wrapAndApplyHeader(last, 0, headerDec).correlationId();
                    if (price == null) {
                        final OrderRejectEncoder e = new OrderRejectEncoder().wrapAndApplyHeader(in, 0, header).correlationId(corr)
                                .refTemplateId(81).reason(CoreRejectReason.UNAUTHORIZED_CLASS).detail(0);
                        deliver(e.encodedLength());
                        break;
                    }
                    priceAck(corr + 7, price == ReferencePriceRefusal.NONE ? ReferencePriceRefusal.OFF : ReferencePriceRefusal.NONE);
                    priceAck(corr, price);
                }
            }
            return true;
        }

        private void deliver(final int bodyLength) {
            talk.onMessage(1L, 0L, in, 0, MessageHeaderEncoder.ENCODED_LENGTH + bodyLength, null);
        }

        private void ack(final long corr, final int template, final AdminResult r) {
            final AdminAckEncoder e = new AdminAckEncoder().wrapAndApplyHeader(in, 0, header).correlationId(corr)
                    .refTemplateId(template).result(r).reason(r == AdminResult.REJECTED ? CoreRejectReason.INVALID.value() : 0)
                    .configVersion(3);
            deliver(e.encodedLength());
        }

        private void priceAck(final long corr, final ReferencePriceRefusal reason) {
            final boolean taken = reason == ReferencePriceRefusal.NONE;
            final ReferencePriceAckEncoder e = new ReferencePriceAckEncoder().wrapAndApplyHeader(in, 0, header).correlationId(corr)
                    .accepted(taken ? 1 : 0).refused(taken ? 0 : 1).firstRefusedMarketId(taken ? 0 : 1).firstReason(reason);
            deliver(e.encodedLength());
        }

        @Override
        public int poll() {
            return 0;
        }

        @Override
        public void keepAlive() {
        }
    }

    private static String[] words(final String line) {
        return line.isEmpty() ? new String[0] : line.split(" ");
    }

    private static ScriptedCore core(final String config) {
        return new ScriptedCore(CoreReferencePrice.parseConfig(words(config)));
    }

    private static ScriptedCore priceCore(final String price) {
        return new ScriptedCore(CoreReferencePrice.parsePrice(words(price)));
    }

    @Test
    public void onlyAWholeCommandLineIsTaken() {
        assertEquals(new CoreReferencePrice.Config(1, 3, false, 0, 0, 0, 0, 0), CoreReferencePrice.parseConfig(words("1 3 off")));
        assertEquals(new CoreReferencePrice.Config(1, 3, true, 7, 15_000_000, 200, 3, 0),
                CoreReferencePrice.parseConfig(words("1 3 record 7 15000000 200 3 0")));
        for (final String bad : new String[] {"", "1", "1 3", "0 3 off", "1 0 off", "1 4294967295 off", "1 3 OFF", "1 3 on", "1 3 off 7",
                "1 3 record", "1 3 record 7 15000000 200 3", "1 3 record 0 15000000 200 3 0", "1 3 record 7 15s 200 3 0",
                "1 3 record 7 15000000 -1 3 0", "1 3 record 7 15000000 200 3 x", "4294967297 3 off"}) {
            assertNull(bad, CoreReferencePrice.parseConfig(words(bad)));
        }
        assertEquals(new CoreReferencePrice.Price(1, 7, 10_050_000_000L), CoreReferencePrice.parsePrice(words("1 7 100.5")));
        assertEquals(new CoreReferencePrice.Price(1, 7, 1L), CoreReferencePrice.parsePrice(words("1 7 0.00000001")));
        assertEquals(new CoreReferencePrice.Price(1, 7, 0L), CoreReferencePrice.parsePrice(words("1 7 none")));
        for (final String bad : new String[] {"", "1 7", "0 7 1", "1 0 1", "1 7 0", "1 7 0.0", "1 7 -1", "1 7 1e3", "1 7 0.000000001",
                "1 7 99999999999999", "1 7 99999999999.99999999 1", "1 7 NONE"}) {
            assertNull(bad, CoreReferencePrice.parsePrice(words(bad)));
        }
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"reference-config", "1"}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"reference-price", "1", "7"}));
    }

    @Test
    public void theSettingsAreSentAndTheAnswerIsPrinted() {
        final ScriptedCore c = core("1 3 record 7 15000000 200 3 500000");
        assertEquals(c.text(), 0, c.run());
        assertEquals("request: reference-config market=1 configVersion=3 mode=RECORD sourceId=7 maxAgeUs=15000000 stepBps=200"
                + " stepConfirm=3 maxSkewUs=500000\nanswer: result=ACCEPTED reason=NONE refTemplateId=82 configVersion=3\n", c.text());
        final var d = new ReferencePriceConfigSetDecoder().wrapAndApplyHeader(c.last, 0, new MessageHeaderDecoder());
        assertEquals(ReferenceMode.RECORD, d.mode());
        assertEquals(1, d.marketId());
        assertEquals(3L, d.configVersion());
        assertEquals(7, d.sourceId());
        assertEquals(15_000_000L, d.maxAgeUs());
        assertEquals(200, d.stepBps());
        assertEquals(3, d.stepConfirm());
        assertEquals(500_000L, d.maxSkewUs());
        assertEquals(0L, d.collarBps() | d.haltBps() | d.haltTrades() | d.requiredRaw());

        final ScriptedCore off = core("1 4 off");
        off.config = AdminResult.DUPLICATE;
        assertEquals("the same settings again are fine", 0, off.run());
        assertEquals(ReferenceMode.OFF,
                new ReferencePriceConfigSetDecoder().wrapAndApplyHeader(off.last, 0, new MessageHeaderDecoder()).mode());
    }

    @Test
    public void refusedSettingsAndNoAnswerAreTold() {
        for (final AdminResult r : new AdminResult[] {AdminResult.REJECTED, AdminResult.STALE}) {
            final ScriptedCore c = core("1 3 off");
            c.config = r;
            assertEquals(4, c.run());
            assertTrue(c.text(), c.text().contains("result=" + r));
        }
        final ScriptedCore silent = core("1 3 off");
        silent.config = null;
        assertEquals("an answer to another command is no answer", 3, silent.run());
    }

    @Test
    public void aTestPriceRegistersFirstAndIsMadeNow() {
        final ScriptedCore c = priceCore("1 7 100.5");
        final long before = System.currentTimeMillis();
        assertEquals(c.text(), 0, c.run());
        assertEquals(List.of(80, 81), c.templates);
        assertEquals("request: reference-price market=1 sourceId=7 state=LIVE price=100.50000000\n"
                + "answer: accepted=1 refused=0 reason=NONE\n", c.text());
        final var entry = new ReferencePricesDecoder().wrapAndApplyHeader(c.last, 0, new MessageHeaderDecoder()).prices().next();
        assertEquals(1, entry.marketId());
        assertEquals(7, entry.sourceId());
        assertEquals(ReferencePriceState.LIVE, entry.state());
        assertEquals(1, entry.sources());
        assertEquals(10_050_000_000L, entry.price());
        final long madeMs = java.util.concurrent.TimeUnit.MICROSECONDS.toMillis(entry.priceTimeUs());
        assertTrue("" + madeMs, madeMs >= before && madeMs <= System.currentTimeMillis());

        final ScriptedCore none = priceCore("1 7 none");
        assertEquals(0, none.run());
        final var end = new ReferencePricesDecoder().wrapAndApplyHeader(none.last, 0, new MessageHeaderDecoder()).prices().next();
        assertEquals(ReferencePriceState.NONE, end.state());
        assertEquals(0L, end.price());
    }

    @Test
    public void aRefusedPriceIsNamed() {
        final ScriptedCore waits = priceCore("1 7 100.5");
        waits.price = ReferencePriceRefusal.STEP_PENDING;
        assertEquals(4, waits.run());
        assertTrue(waits.text(), waits.text().contains("answer: accepted=0 refused=1 reason=STEP_PENDING"));
        final ScriptedCore wrongKey = priceCore("1 7 100.5");
        wrongKey.price = null;
        assertEquals(4, wrongKey.run());
        assertTrue(wrongKey.text(), wrongKey.text().contains("refused reason=UNAUTHORIZED_CLASS refTemplateId=81"));
        final ScriptedCore unregistered = priceCore("1 7 100.5");
        unregistered.register = AdminResult.REJECTED;
        assertEquals(4, unregistered.run());
        assertEquals("no price without a registration", List.of(80), unregistered.templates);
    }
}
