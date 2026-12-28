// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.hold.HoldRules;
import com.openexchange.core.application.engine.order.AddMarketTest;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.ExchangeState;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.AddMarketCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import com.openexchange.core.infrastructure.generated.*;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static com.openexchange.core.application.engine.feed.V3Rig.MKT;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Every command of the schema as a frame, in a held and in a sealed exchange: the answer, its reason, and the bytes of the
 * whole state before and after. The expected table is written out here, apart from the one the core uses.
 */
public class ExchangeHoldFramesTest {

    private static final String ID = "restore-0001", BRANCH = "successor-0001";
    private static final long CORR = 4_711;

    /** Held / sealed: R refused and nothing changed, S served, D dropped without an answer and nothing changed. */
    private static final Map<Integer, String> TABLE = new TreeMap<>();

    static {
        for (final int t : new int[] {1, 2, 32, 50, 51, 52, 70, 74, 77, 78, 90}) {
            TABLE.put(t, "RR"); // 77 changes a time here; higher bounds are in HoldAndLimitsTest
        }
        for (final int t : new int[] {60, 61, 62, 63, 64, 67, 68, 69, 81}) {
            TABLE.put(t, "SD");
        }
        for (final int t : new int[] {66, 71, 72, 73, 76, 79, 82, 84}) {
            TABLE.put(t, "SR"); // 73 is a SUSPEND here; an OPEN has its own test
        }
        for (final int t : new int[] {7, 53, 54, 55, 56, 65, 80, 83, 85, 86, 89}) {
            TABLE.put(t, "SS");
        }
        TABLE.put(87, "SR"); // the lift
        TABLE.put(88, "SR"); // the seal itself; its equal repeat is in ExchangeHoldTest
    }

    private final CoreFrameEncoders enc = new CoreFrameEncoders();
    private final UnsafeBuffer buf = new UnsafeBuffer(new byte[2_048]);
    private final MessageHeaderEncoder header = new MessageHeaderEncoder();

    private byte[] out(final int body) {
        final byte[] b = new byte[MessageHeaderEncoder.ENCODED_LENGTH + body];
        buf.getBytes(0, b);
        return b;
    }

    private byte[] hold(final ExchangeHoldAction action, final String id) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new ExchangeHoldEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).action(action).restoreId(id)
                .encodedLength());
    }

    private byte[] seal(final String id, final String branch, final long money, final int missing) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final ExchangeSealEncoder e = new ExchangeSealEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).restoreId(id)
                .successorBranch(branch).expectedMoneySeq(money);
        buf.putInt(MessageHeaderEncoder.ENCODED_LENGTH + ExchangeSealEncoder.acceptedMissingEncodingOffset(), missing,
                java.nio.ByteOrder.LITTLE_ENDIAN);
        return out(e.encodedLength());
    }

    private static void send(final V3Rig r, final byte[] frame) {
        r.mark();
        r.demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, r.now);
    }

    /** Orders 1 (buy) and 2 (sell) rest at the match engine; nothing is on its way. */
    private V3Rig running() {
        final V3Rig r = V3Rig.open();
        send(r, journal(true));
        r.deposit(1, USD, 1_000_000 * ONE);
        r.deposit(2, V3Rig.BTC, 1_000 * ONE);
        r.create(r.limit(1, 0, 100 * ONE, 2 * ONE));
        r.create(r.limit(2, 1, 100 * ONE, 2 * ONE));
        r.ack(1, 0, 101);
        r.ack(2, 0, 202);
        for (long o = 1; o <= 2; o++) {
            final var b = ReleaseTestSupport.entry(r, o);
            if (b != null) {
                r.releaseEntry(o, b.floor, b.scope, 0);
            }
        }
        assertEquals("nothing on its way", 0, r.engine.holdView().missing());
        return r;
    }

    private V3Rig held() {
        final V3Rig r = running();
        send(r, hold(ExchangeHoldAction.HOLD, ID));
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        assertEquals(ExchangeState.HELD, r.engine.hold().state());
        return r;
    }

    private V3Rig sealed() {
        final V3Rig r = held();
        send(r, seal(ID, BRANCH, r.engine.getJournalSeq(), 0));
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        assertEquals(ExchangeState.SEALED, r.engine.hold().state());
        return r;
    }

    /** A command of {@code template} that an open exchange would take; a new template has no case and fails here. */
    private byte[] frame(final int template, final V3Rig r) {
        final long js = r.jseq + 1, eg = r.egress + 1;
        switch (template) {
            case 1: return enc.deposit(CORR, 1, USD, ONE, 9, 901);
            case 2: return enc.withdraw(CORR, 1, USD, ONE, 9, 902);
            case 7: return feedPosition();
            case 32: return journal(!r.engine.isMoneyJournalEnabled());
            case 50: return enc.create(CORR, 1, 0, 9, 903, MKT, 0, 0, 0, 100 * ONE, ONE, 0, 0, 0, 0, 0);
            case 51: return enc.cancel(CORR, 1, 1, 9, 904);
            case 52: return enc.amend(CORR, 1, 1, 9, 905, 0, ONE);
            case 53: return enc.orderSnapshot(CORR, 1, 0);
            case 54: return enc.orderEvents(CORR, 1, 10);
            case 55: return enc.userBalances(CORR, 1);
            case 56: return enc.coreConfigRequest(CORR);
            case 60: return enc.tick(MKT, 5, 99 * ONE, 101 * ONE, 0, 0);
            case 61: return enc.trade(trade(eg, js));
            case 62: return enc.tradeBatch(List.of(trade(eg, js)));
            case 63: return enc.terminal(eg, 101, 1, MKT, V3Rig.ME_CANCELLED, r.now, 1, js);
            case 64: return enc.outcome(eg, 1, 0, 1, 1, 0, 100 * ONE, 2 * ONE, 0, MKT, 0, 0, 0, r.now, 101, 0, 0, js);
            case 65: return enc.pendingDispatch(CORR, 0, 16);
            case 66: return enc.feedHalt(CORR, 1, V3Rig.EPOCH, js, js + 4);
            case 67: return enc.release(eg, js, V3Rig.EPOCH, 1, 0, 0, 0, 0);
            case 68: return enc.meEngineConfig(eg, js, V3Rig.EPOCH, 2, 3);
            case 69: return marketAdded(eg, js);
            case 70: return enc.coreConfig(CORR, 5, 5, V3Genesis.TICK, V3Genesis.TICK, 1_000_000_000_000_000L, 1);
            case 71: return enc.riskConfig(CORR, 7, MKT, 10, 20, 500);
            case 72: return enc.breaker(CORR, MKT, true);
            case 73: return enc.gate(CORR, MKT, false);
            case 74: return enc.quarantine(CORR, 1);
            case 76: return enc.feedLatchClear(CORR, 1, js);
            case 77: return enc.limits(CORR, 2, 60_000, 120_000, 1_024);
            case 78: return AddMarketTest.frame(addMarket(r));
            case 79: return enc.accountLock(CORR, 9, 906, 1, 0, 1, 1, 1);
            case 80: return enc.register(CORR, SessionClass.GATEWAY);
            case 81: return prices(r);
            case 82: return priceConfig();
            case 83: return enc.startCheckReport(StartCheckPart.MATCH, 5);
            case 84: return pass();
            case 85: return haltState();
            case 86: return ledgerPage();
            case 87: return hold(ExchangeHoldAction.LIFT, ID);
            case 88: return seal(ID, "successor-0002", r.engine.getJournalSeq(), 0);
            case 89: return query();
            case 90: return enc.adminCancel(CORR, 1, 1, 9, 907);
            default: throw new AssertionError("template " + template + " is new: give it a row in HoldRules and here, and a frame");
        }
    }

    private static CoreFrameEncoders.Trade trade(final long eg, final long js) {
        return new CoreFrameEncoders.Trade(eg, 1, MKT, 202, 2, 101, 1, 100 * ONE, ONE, false, 1_700_000_000_000L, 2, 1, js);
    }

    private byte[] marketAdded(final long eg, final long js) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new MeMarketAddedEncoder().wrapAndApplyHeader(buf, 0, header).egressSeq(eg).journalSeq(js).meEpoch(V3Rig.EPOCH)
                .configVersion(2).marketId(40).symbol("X-Y").minPrice(1).maxPrice(100).tickSize(1).encodedLength());
    }

    private static AddMarketCommand addMarket(final V3Rig r) {
        final RiskConfigSetCommand risk = new RiskConfigSetCommand();
        risk.configVersion = 1;
        return new AddMarketCommand(CORR, V3Rig.EPOCH, r.engine.coreConfig().recorded().configVersion,
                new MarketDef(40, "X-Y", 3, 0, 1, 1, 100, 1), new AssetDef[0], risk, 50, ONE);
    }

    private byte[] feedPosition() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new QueryFeedPositionEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).encodedLength());
    }

    private byte[] haltState() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new RequestHaltStateEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).encodedLength());
    }

    private byte[] ledgerPage() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new RequestLedgerPageEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).changedSince(0).afterUserId(0)
                .maxRows(100).encodedLength());
    }

    private byte[] journal(final boolean on) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new SetMoneyJournalEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR)
                .enabled(on ? BoolFlag.TRUE : BoolFlag.FALSE).encodedLength());
    }

    private byte[] pass() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new StartCheckPassEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).term(1).checkTimeUs(1)
                .part(StartCheckPart.MATCH).encodedLength());
    }

    private byte[] query() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new RequestExchangeHoldEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).encodedLength());
    }

    private byte[] prices(final V3Rig r) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final ReferencePricesEncoder e = new ReferencePricesEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR);
        final var g = e.pricesCount(1).next();
        g.marketId(MKT).sourceId(1).state(ReferencePriceState.get((short) 1)).sources((short) 3).price(100 * ONE).priceTimeUs(r.now)
                .ageUs(0);
        return out(e.encodedLength());
    }

    private byte[] priceConfig() {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        return out(new ReferencePriceConfigSetEncoder().wrapAndApplyHeader(buf, 0, header).correlationId(CORR).configVersion(3)
                .marketId(MKT).mode(ReferenceMode.get((short) 0)).required(BoolFlag.FALSE).encodedLength());
    }

    // ---------------------------------------------------------------- the table

    @Test
    public void everyCommandHasARow() {
        for (int t = 0; t < 256; t++) {
            assertEquals("template " + t + ": a row for each ingress template and for no other", CoreSbeDemuxer.isIngressTemplate(t),
                    HoldRules.hasRow(t));
            assertEquals("template " + t + ": the table of this test", CoreSbeDemuxer.isIngressTemplate(t), TABLE.containsKey(t));
        }
        // a command that is forgotten is refused
        assertEquals(HoldRules.Verdict.REFUSE, HoldRules.verdict(ExchangeState.HELD, 200));
        assertEquals(HoldRules.Verdict.REFUSE, HoldRules.verdict(ExchangeState.SEALED, 200));
        assertEquals(HoldRules.Verdict.SERVE, HoldRules.verdict(ExchangeState.OPEN, 200));
    }

    @Test
    public void everyRowWhileHeld() {
        for (final Map.Entry<Integer, String> row : TABLE.entrySet()) {
            check(held(), row.getKey(), row.getValue().charAt(0), false);
        }
    }

    @Test
    public void everyRowWhenSealed() {
        for (final Map.Entry<Integer, String> row : TABLE.entrySet()) {
            check(sealed(), row.getKey(), row.getValue().charAt(1), true);
        }
    }

    private void check(final V3Rig r, final int template, final char expected, final boolean sealed) {
        final String what = (sealed ? "sealed" : "held") + ", template " + template;
        final byte[] frame = frame(template, r);
        final byte[] before = ReleaseTestSupport.image(r.engine);
        final long refused = r.engine.hold().refusedCount(), dropped = r.engine.hold().droppedCount();
        final long cursor = r.cursor(), poison = r.demuxer.decodeRejectCount();
        send(r, frame);
        assertEquals(what + ": the frame itself is good", poison, r.demuxer.decodeRejectCount());
        final byte[] after = ReleaseTestSupport.image(r.engine);
        switch (expected) {
            case 'D':
                assertArrayEquals(what, before, after);
                assertEquals(what + ": no answer", List.of(), r.renders());
                assertEquals(what + ": counted", dropped + 1, r.engine.hold().droppedCount());
                break;
            case 'R':
                assertArrayEquals(what, before, after);
                assertEquals(what + ": one answer, got " + r.events(), 1, r.events().size());
                assertEquals(what, sealed ? "EXCHANGE_SEALED" : "EXCHANGE_HELD", reason(r.events().get(0), template));
                assertEquals(what + ": counted", refused + (template == 87 || template == 88 ? 0 : 1), r.engine.hold().refusedCount());
                break;
            default:
                assertEquals(what + ": not refused", refused, r.engine.hold().refusedCount());
                assertEquals(what + ": not dropped", dropped, r.engine.hold().droppedCount());
                assertTrue(what + ": " + r.renders(), template == 88 || !r.renders().toString().contains("EXCHANGE_"));
                if (template >= 61 && template <= 64 || template >= 67 && template <= 69) {
                    assertEquals(what + ": the feed goes on", cursor + 1, r.cursor());
                }
        }
        ReleaseTestSupport.checkInvariants(r, what);
    }

    /** The name of the reason, whatever kind of answer it is. */
    private static String reason(final CoreEngineEvent e, final int template) {
        if (e instanceof CoreEngineEvent.AdminAck a) {
            assertEquals(template, a.refTemplateId());
            assertEquals(CORR, a.correlationId());
            assertEquals(AdminResult.REJECTED, a.result());
            for (final CoreRejectReason x : CoreRejectReason.values()) {
                if (x.code() == a.reason()) {
                    return x.name();
                }
            }
        } else if (e instanceof CoreEngineEvent.OrderReject o) {
            assertEquals(template, o.refTemplateId());
            assertEquals(CORR, o.correlationId());
            return o.reason().name();
        } else if (e instanceof CoreEngineEvent.DepositReject d) {
            assertEquals(1, template);
            return d.reason().name();
        } else if (e instanceof CoreEngineEvent.WithdrawReject w) {
            assertEquals(2, template);
            return w.reason().name();
        }
        return e.toString();
    }

    // ---------------------------------------------------------------- what the table cannot say

    @Test
    public void aDecidedRequestKeepsItsAnswer() {
        final V3Rig r = running();
        final List<byte[]> frames = List.of(enc.deposit(CORR, 1, USD, ONE, 9, 1), enc.withdraw(CORR, 1, USD, ONE, 9, 2),
                enc.create(CORR, 1, 0, 9, 3, MKT, 0, 0, 0, 90 * ONE, ONE, 0, 0, 0, 0, 0), enc.cancel(CORR, 1, 1, 9, 4),
                enc.create(CORR, 1, 0, 9, 5, MKT, 0, 0, 0, 90 * ONE, 1_000_000 * ONE, 0, 0, 0, 0, 0));
        final List<List<CoreEngineEvent>> again = new ArrayList<>();
        for (final byte[] f : frames) {
            send(r, f);
        }
        for (final byte[] f : frames) {
            send(r, f);
            again.add(List.copyOf(r.events()));
        }
        send(r, hold(ExchangeHoldAction.HOLD, ID));
        for (int state = 0; state < 2; state++) {
            final byte[] before = ReleaseTestSupport.image(r.engine);
            for (int i = 0; i < frames.size(); i++) {
                send(r, frames.get(i));
                assertEquals("frame " + i, again.get(i), r.events());
            }
            assertArrayEquals(before, ReleaseTestSupport.image(r.engine));
            send(r, seal(ID, BRANCH, r.engine.getJournalSeq(), r.engine.holdView().missing()));
            assertTrue(r.engine.hold().sealed());
        }
    }

    /** The refused frames are ones an open exchange takes: here each changes the state. */
    @Test
    public void anOpenExchangeTakesTheRefusedFrames() {
        for (final int t : new int[] {1, 2, 32, 50, 51, 52, 70, 74, 77}) { // 90 needs an exchange that only cancels: AdminCancelTest
            final V3Rig r = running();
            if (t == 32) {
                r.engine.setMoneyJournalEnabled(false); // a journal with records is switched on only
            }
            final byte[] before = ReleaseTestSupport.image(r.engine);
            send(r, frame(t, r));
            assertFalse("template " + t + ": " + r.events(), java.util.Arrays.equals(before, ReleaseTestSupport.image(r.engine)));
        }
    }

    @Test
    public void anOpenIsRefusedAndAnEqualConfigIsADuplicate() {
        for (final V3Rig r : new V3Rig[] {held(), sealed()}) {
            final int reason = (r.engine.hold().sealed() ? CoreRejectReason.EXCHANGE_SEALED : CoreRejectReason.EXCHANGE_HELD).code();
            for (final byte[] f : new byte[][] {enc.gate(CORR, 0, true), enc.gate(CORR, MKT, true),
                    enc.gate(CORR, 0, true, GateReason.BRIDGE_HALT)}) {
                final byte[] before = ReleaseTestSupport.image(r.engine);
                send(r, f);
                assertEquals(reason, r.onlyAck().reason());
                assertArrayEquals(before, ReleaseTestSupport.image(r.engine));
            }
            r.mark();
            r.engine.applyCoreConfig(V3Genesis.config(V3Genesis.GENESIS_CONFIG_VERSION, 5), r.now);
            assertEquals(AdminResult.DUPLICATE, r.onlyAck().result());
        }
    }

    @Test
    public void aBadFrameChangesNothing() {
        final V3Rig r = running();
        final byte[] action = hold(ExchangeHoldAction.HOLD, ID);
        action[MessageHeaderEncoder.ENCODED_LENGTH + ExchangeHoldEncoder.actionEncodingOffset()] = 3;
        final byte[] tail = hold(ExchangeHoldAction.HOLD, ID);
        final int id = MessageHeaderEncoder.ENCODED_LENGTH + ExchangeHoldEncoder.restoreIdEncodingOffset();
        tail[id + 63] = 'x'; // a byte behind the end
        final byte[] high = hold(ExchangeHoldAction.HOLD, ID);
        high[id + 2] = (byte) 0xE9;
        final byte[] before = ReleaseTestSupport.image(r.engine);
        for (final byte[] f : new byte[][] {action, tail, high}) {
            send(r, f);
            assertEquals(ExchangeState.OPEN, r.engine.hold().state());
            assertEquals("an unknown action is counted, not answered", f == action ? 0 : 1, r.events().size());
            assertArrayEquals(before, ReleaseTestSupport.image(r.engine));
        }
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(CoreRejectReason.INVALID.code(), r.onlyAck().reason());
        final byte[] full = hold(ExchangeHoldAction.HOLD, "a".repeat(64));
        send(r, full);
        assertEquals("64 characters have no zero behind them", "a".repeat(64), r.engine.hold().restoreId());
    }

    @Test
    public void onlyAnAdministratorMaySendThem() {
        for (final SessionClass c : SessionClass.values()) {
            if (c == SessionClass.UNSET || c == SessionClass.NULL_VAL || c == SessionClass.REPLICA) {
                continue;
            }
            final V3Rig r = running();
            r.openSession(77, c);
            final byte[] register = enc.register(1, c);
            r.demuxer.dispatch(77, new UnsafeBuffer(register), 0, register.length, r.now);
            for (final byte[] f : new byte[][] {hold(ExchangeHoldAction.HOLD, ID), query(), seal(ID, BRANCH, r.engine.getJournalSeq(), 0)}) {
                r.demuxer.dispatch(77, new UnsafeBuffer(f), 0, f.length, r.now);
            }
            assertEquals(c.name(), c == SessionClass.ADMIN ? ExchangeState.SEALED : ExchangeState.OPEN, r.engine.hold().state());
            assertEquals(c.name(), c == SessionClass.ADMIN ? 3 : 0, r.sink.holds().size());
        }
    }

    /** The state everybody is told comes from the frame itself: an outcome changes what is missing, a quote does not. */
    @Test
    public void theFrameThatChangesWhatIsMissingTellsIt() {
        final V3Rig r = running();
        send(r, enc.create(CORR, 1, 0, 9, 30, MKT, 0, 0, 0, 90 * ONE, ONE, 0, 0, 0, 0, 0));
        final long order = r.first(CoreEngineEvent.OrderAck.class).orderId();
        send(r, hold(ExchangeHoldAction.HOLD, ID));
        final int told = r.sink.holds().size();
        send(r, enc.tick(MKT, 5, 99 * ONE, 101 * ONE, 0, 0));
        assertEquals(told, r.sink.holds().size());
        send(r, enc.outcome(++r.egress, order, 0, 1, order, 0, 90 * ONE, ONE, 0, MKT, 0, 0, 0, r.now, 303, 0, 0, ++r.jseq));
        assertEquals(told + 1, r.sink.holds().size());
        assertTrue(r.sink.holds().get(told), r.sink.holds().get(told).startsWith("ALL 0 HELD"));
    }

    /** After a seal: frames of every command, good ones and ones with random bodies, and none moves anything. */
    @Test
    public void noFrameMovesASealedExchange() {
        final V3Rig r = sealed();
        final Random rnd = new Random(20261224);
        final byte[] before = ReleaseTestSupport.image(r.engine);
        int sent = 0;
        for (int i = 0; i < 4_000; i++) {
            final Integer[] templates = TABLE.keySet().toArray(new Integer[0]);
            final int t = templates[rnd.nextInt(templates.length)];
            final byte[] f = frame(t, r);
            if (rnd.nextInt(3) != 0) {
                for (int k = 1 + rnd.nextInt(6); k > 0 && f.length > MessageHeaderEncoder.ENCODED_LENGTH; k--) {
                    f[MessageHeaderEncoder.ENCODED_LENGTH + rnd.nextInt(f.length - MessageHeaderEncoder.ENCODED_LENGTH)] =
                            (byte) rnd.nextInt();
                }
            }
            send(r, f);
            sent++;
            assertArrayEquals("frame " + i + ", template " + t, before, ReleaseTestSupport.image(r.engine));
        }
        assertEquals(4_000, sent);
        assertTrue(r.engine.hold().droppedCount() > 100 && r.engine.hold().refusedCount() > 100);
    }

    @Test
    public void moneyRefusalsHaveTheirOwnReasons() {
        final V3Rig r = held();
        send(r, frame(1, r));
        assertEquals(RejectReason.EXCHANGE_HELD, r.first(CoreEngineEvent.DepositReject.class).reason());
        final V3Rig s = sealed();
        send(s, frame(2, s));
        assertEquals(RejectReason.EXCHANGE_SEALED, s.first(CoreEngineEvent.WithdrawReject.class).reason());
    }
}
