// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.bridge;

import com.openexchange.core.infrastructure.generated.AdminAckEncoder;
import com.openexchange.core.infrastructure.generated.AdminResult;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.BreakerAction;
import com.openexchange.core.infrastructure.generated.CircuitBreakerDecoder;
import com.openexchange.core.infrastructure.generated.CoreConfigReportEncoder;
import com.openexchange.core.infrastructure.generated.CoreRejectReason;
import com.openexchange.core.infrastructure.generated.GateState;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderRejectEncoder;
import com.openexchange.core.infrastructure.generated.RequestCoreConfigDecoder;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The market halt commands: their arguments, the frames they send, and what they make of each answer and read-back. */
public class CoreMarketHaltTest {

    private static final CoreMarketHalt.Waits SHORT = new CoreMarketHalt.Waits(100, 100, 20);
    private static final int OTHER_MARKET = 2;

    /** A core that answers each frame at once, as scripted. */
    private static final class ScriptedCore implements AdminSession.Link {
        final CoreMarketHalt.Conversation talk;
        final MessageHeaderEncoder header = new MessageHeaderEncoder();
        final MessageHeaderDecoder headerDec = new MessageHeaderDecoder();
        final UnsafeBuffer in = new UnsafeBuffer(new byte[4096]);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        AdminResult result = AdminResult.ACCEPTED;      // null: no answer
        boolean refuseCommand;                          // an OrderReject instead of an AdminAck
        boolean refuseRead;
        int silentReads;                                // reads that get no answer
        int reportedMarket = 1;
        BoolFlag breaker = BoolFlag.TRUE;
        GateState marketGate = GateState.OPEN;
        GateState globalGate = GateState.OPEN;
        boolean foreign;                                // the opposite answers under other correlation ids too
        int commands;
        int reads;
        boolean sayRequestFirst;

        ScriptedCore(final boolean halt) {
            talk = new CoreMarketHalt.Conversation(CoreMarketHalt.parse(halt, new String[] {"1"}));
        }

        int run() {
            final PrintStream shown = new PrintStream(out, true, StandardCharsets.UTF_8);
            try {
                return CoreMarketHalt.converse(this, talk, SHORT, shown);
            } catch (final IllegalStateException lost) {
                return CoreMarketHalt.lost(talk, shown); // as AdminSession.run: a frame may meet its deadline while it is sent
            }
        }

        String text() {
            return out.toString(StandardCharsets.UTF_8);
        }

        @Override
        public boolean offer(final DirectBuffer buffer, final int length) {
            headerDec.wrap(buffer, 0);
            if (headerDec.templateId() == CircuitBreakerDecoder.TEMPLATE_ID) {
                commands++;
                sayRequestFirst = text().startsWith("request: ");
                final CircuitBreakerDecoder c = new CircuitBreakerDecoder().wrapAndApplyHeader(buffer, 0, headerDec);
                assertEquals(1, c.marketId());
                assertEquals("MANUAL", 0, c.reason());
                if (foreign) {
                    ack(c.correlationId() + 2, AdminResult.REJECTED);
                }
                if (refuseCommand) {
                    reject(c.correlationId());
                } else if (result != null) {
                    ack(c.correlationId(), result);
                }
                if (foreign) {
                    ack(c.correlationId() + 2, AdminResult.REJECTED);
                }
                return true;
            }
            final RequestCoreConfigDecoder r = new RequestCoreConfigDecoder().wrapAndApplyHeader(buffer, 0, headerDec);
            reads++;
            if (foreign) {
                report(r.correlationId() + 2, breaker == BoolFlag.TRUE ? BoolFlag.FALSE : BoolFlag.TRUE);
            }
            if (refuseRead) {
                reject(r.correlationId());
            } else if (reads > silentReads) {
                report(r.correlationId(), breaker);
            }
            return true;
        }

        @Override
        public int poll() {
            return 0;
        }

        @Override
        public void keepAlive() {
        }

        private void deliver(final int bodyLength) {
            talk.onMessage(1L, 0L, in, 0, MessageHeaderEncoder.ENCODED_LENGTH + bodyLength, null);
        }

        private void ack(final long corr, final AdminResult r) {
            final AdminAckEncoder e = new AdminAckEncoder();
            e.wrapAndApplyHeader(in, 0, header).correlationId(corr).refTemplateId(CircuitBreakerDecoder.TEMPLATE_ID).result(r)
                    .reason(r == AdminResult.REJECTED ? CoreRejectReason.UNKNOWN_MARKET.value() : 0).configVersion(0);
            deliver(e.encodedLength());
        }

        private void reject(final long corr) {
            final OrderRejectEncoder e = new OrderRejectEncoder();
            e.wrapAndApplyHeader(in, 0, header).correlationId(corr).reason(CoreRejectReason.UNAUTHORIZED_CLASS).detail(0);
            deliver(e.encodedLength());
        }

        /** The other market always reports the opposite breaker, so reading the wrong row is seen. */
        private void report(final long corr, final BoolFlag value) {
            final CoreConfigReportEncoder e = new CoreConfigReportEncoder().wrapAndApplyHeader(in, 0, header)
                    .correlationId(corr).gateState(globalGate).asOfLogPosition(77);
            e.gateReasons().clear().recovery(globalGate == GateState.SUSPENDED);
            final CoreConfigReportEncoder.MarketsEncoder m = e.marketsCount(2);
            m.next().marketId(reportedMarket).symbol("BTC-USD").gateState(marketGate).circuitBreaker(value)
                    .gateReasons().clear().admin(marketGate == GateState.SUSPENDED);
            m.next().marketId(OTHER_MARKET).symbol("ETH-USD").gateState(GateState.OPEN)
                    .circuitBreaker(value == BoolFlag.TRUE ? BoolFlag.FALSE : BoolFlag.TRUE).gateReasons().clear();
            e.assetsCount(0);
            deliver(e.encodedLength());
        }
    }

    private static ScriptedCore halt() {
        return new ScriptedCore(true);
    }

    private static ScriptedCore reopen() {
        final ScriptedCore c = new ScriptedCore(false);
        c.breaker = BoolFlag.FALSE;
        return c;
    }

    @Test
    public void onlyOneWholePositiveMarketIdIsTaken() {
        assertEquals(new CoreMarketHalt.Request(true, 7), CoreMarketHalt.parse(true, new String[] {"7"}));
        assertEquals(new CoreMarketHalt.Request(false, Integer.MAX_VALUE), CoreMarketHalt.parse(false, new String[] {"2147483647"}));
        // 4294967297 is 1 when cut to 32 bits
        for (final String[] bad : new String[][] {{}, {"0"}, {"-1"}, {"+1"}, {"x"}, {""}, {" 1"}, {"1.0"}, {"0x1"}, {"BTC-USD"}, {"1", "2"},
                {"1", ""}, {"2147483648"}, {"4294967297"}, {"99999999999999999999"}}) {
            assertNull(String.join(" ", bad), CoreMarketHalt.parse(true, bad));
            assertNull(String.join(" ", bad), CoreMarketHalt.parse(false, bad));
        }
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"market-halt"}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"market-halt", "0"}));
        assertEquals(BridgeMain.EXIT_USAGE, BridgeMain.run(new String[] {"market-reopen", "1", "2"}));
    }

    @Test
    public void aHaltTripsAndAReopenResets() {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        for (final boolean halt : new boolean[] {true, false}) {
            new ScriptedCore(halt).talk.encodeCommand(buf);
            assertEquals(halt ? BreakerAction.TRIP : BreakerAction.RESET,
                    new CircuitBreakerDecoder().wrapAndApplyHeader(buf, 0, new MessageHeaderDecoder()).action());
        }
    }

    @Test
    public void anAcceptedHaltIsDoneAfterTheReadBack() {
        final ScriptedCore c = halt();
        assertEquals(c.text(), 0, c.run());
        assertTrue("the request is printed before it is sent", c.sayRequestFirst);
        assertEquals(1, c.reads);
        assertEquals("request: market-halt market=1 circuitBreaker=TRIP reason=MANUAL\n"
                + "answer: result=ACCEPTED reason=NONE refTemplateId=72 configVersion=0\n"
                + "read back: market=1 symbol=BTC-USD circuitBreaker=TRIPPED logPosition=77\n"
                + "done: market 1 is halted\n", c.text().replace(System.lineSeparator(), "\n"));
    }

    @Test
    public void aDuplicateIsNamedAndStillReadBack() {
        final ScriptedCore halted = halt();
        halted.result = AdminResult.DUPLICATE;
        assertEquals(halted.text(), 0, halted.run());
        assertTrue(halted.text(), halted.text().contains("market 1 was already halted"));
        assertEquals(1, halted.reads);
        final ScriptedCore open = reopen();
        open.result = AdminResult.DUPLICATE;
        assertEquals(open.text(), 0, open.run());
        assertTrue(open.text(), open.text().contains("market 1 was already open"));
        final ScriptedCore lie = halt();
        lie.result = AdminResult.DUPLICATE;
        lie.breaker = BoolFlag.FALSE;
        assertEquals(lie.text(), 5, lie.run());
    }

    @Test
    public void aRefusalIsPrintedByNameAndNothingIsRead() {
        for (final AdminResult r : new AdminResult[] {AdminResult.REJECTED, AdminResult.STALE, AdminResult.ADOPTED}) {
            final ScriptedCore c = halt();
            c.result = r;
            assertEquals(c.text(), 4, c.run());
            assertTrue(c.text(), c.text().contains("result=" + r));
            assertEquals(r != AdminResult.REJECTED, !c.text().contains("reason=UNKNOWN_MARKET"));
            assertEquals(0, c.reads);
            assertFalse(c.text(), c.text().contains("done"));
        }
        final ScriptedCore c = halt();
        c.refuseCommand = true;
        assertEquals(c.text(), 4, c.run());
        assertTrue(c.text(), c.text().contains("answer: refused reason=UNAUTHORIZED_CLASS"));
    }

    @Test
    public void noAnswerIsUnknownAndTheCommandIsSentOnce() {
        final ScriptedCore c = halt();
        c.result = null;
        assertEquals(3, c.run());
        assertEquals(1, c.commands);
        assertFalse(c.text(), c.text().contains("done"));
    }

    @Test
    public void aReadBackThatDisagreesIsNotDone() {
        for (final ScriptedCore c : new ScriptedCore[] {halt(), reopen()}) {
            c.breaker = c.breaker == BoolFlag.TRUE ? BoolFlag.FALSE : BoolFlag.TRUE;
            assertNotConfirmed(c, "does not report the breaker as asked");
        }
        final ScriptedCore noValue = reopen();
        noValue.breaker = BoolFlag.NULL_VAL;
        assertNotConfirmed(noValue, "circuitBreaker=UNKNOWN_255");
        final ScriptedCore absent = halt();
        absent.reportedMarket = 3;
        assertNotConfirmed(absent, "market=1 is not in the config report");
        final ScriptedCore refused = halt();
        refused.refuseRead = true;
        assertNotConfirmed(refused, "read back: refused reason=UNAUTHORIZED_CLASS");
    }

    @Test
    public void aReadBackThatDoesNotComeIsAskedAgainAndThenNotDone() {
        final ScriptedCore late = halt();
        late.silentReads = 1;
        assertEquals(late.text(), 0, late.run());
        assertEquals(2, late.reads);
        final ScriptedCore never = halt();
        never.silentReads = Integer.MAX_VALUE;
        assertNotConfirmed(never, "");
        assertTrue(never.text(), never.text().contains("no config report within 100 ms")
                || never.text().contains("the core was lost before the read-back")); // a read was due at the deadline itself
        assertTrue("asked again: " + never.reads, never.reads > 1);
    }

    @Test
    public void aLostCoreIsUnknownBeforeTheAnswerAndNotConfirmedAfterIt() {
        final ScriptedCore before = halt();
        final PrintStream out = new PrintStream(before.out, true, StandardCharsets.UTF_8);
        assertEquals(3, CoreMarketHalt.lost(before.talk, out));
        before.offer(command(before), 0);
        assertEquals(5, CoreMarketHalt.lost(before.talk, out));
        assertTrue(before.text(), before.text().contains("NOT CONFIRMED"));
    }

    private static UnsafeBuffer command(final ScriptedCore c) {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
        c.talk.encodeCommand(buf);
        return buf;
    }

    private static void assertNotConfirmed(final ScriptedCore c, final String why) {
        assertEquals(c.text(), 5, c.run());
        assertTrue(c.text(), c.text().contains("NOT CONFIRMED") && c.text().contains(why));
        assertFalse(c.text(), c.text().contains("done:"));
    }

    @Test
    public void framesOfAnotherCorrelationAreIgnored() {
        final ScriptedCore c = halt();
        c.foreign = true;
        assertEquals(c.text(), 0, c.run());
        assertTrue(c.text(), c.text().contains("result=ACCEPTED") && c.text().contains("circuitBreaker=TRIPPED"));
    }

    @Test
    public void aReopenSaysWhetherAGateStillStopsOrders() {
        final ScriptedCore open = reopen();
        assertEquals(open.text(), 0, open.run());
        assertTrue(open.text(), open.text().contains("gate: market=OPEN reasons={} global=OPEN reasons={}"));
        assertFalse(open.text(), open.text().contains("NO orders"));
        final ScriptedCore market = reopen();
        market.marketGate = GateState.SUSPENDED;
        assertEquals(market.text(), 0, market.run());
        assertTrue(market.text(), market.text().contains("gate: market=SUSPENDED reasons={admin} global=OPEN"));
        assertTrue(market.text(), market.text().contains("still takes NO orders"));
        final ScriptedCore global = reopen();
        global.globalGate = GateState.SUSPENDED;
        assertEquals(global.text(), 0, global.run());
        assertTrue(global.text(), global.text().contains("global=SUSPENDED reasons={recovery}"));
        assertTrue(global.text(), global.text().contains("still takes NO orders"));
    }
}
