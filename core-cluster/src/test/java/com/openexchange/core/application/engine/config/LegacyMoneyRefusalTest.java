// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.InitTradeHighWaterCommand;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.EgressChannelsEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SettleBatchEncoder;
import com.openexchange.core.infrastructure.generated.SettleEncoder;
import com.openexchange.core.infrastructure.generated.TerminalReleaseEncoder;
import org.junit.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * 7.2 rows 3 and 5: the legacy settle templates (Settle 5, SettleBatch 33, TerminalRelease 6) and the InitTradeHighWater
 * primer are refused, and a TOOL or ADMIN Hold/Release naming a core orderId is refused.
 */
public class LegacyMoneyRefusalTest {

    private static int register(final V3Rig r, final SessionClass cls) {
        final RegisterSessionEncoder e = new RegisterSessionEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .correlationId(8_000).sessionClass(cls).readerKind((short) 0).resumable(BoolFlag.TRUE).identity(0).sourceEpoch(0);
        final EgressChannelsEncoder ch = e.channels().clear();
        ch.acks(true).control(true).settlements(true);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int settle(final V3Rig r) {
        final SettleEncoder e = new SettleEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .tradeId(r.engine.getLastAppliedTradeId() + 1).marketId(1).takerOrderId(5_011).takerUserId(9).makerOrderId(5_022)
                .makerUserId(10).price(100 * ONE).quantity(ONE).takerIsBuy(BoolFlag.TRUE).journalPosition(7_777);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int settleBatch(final V3Rig r) {
        final SettleBatchEncoder e = new SettleBatchEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header());
        e.settlesCount(1).next().tradeId(r.engine.getLastAppliedTradeId() + 1).marketId(1).takerOrderId(5_011).takerUserId(9)
                .makerOrderId(5_022).makerUserId(10).price(100 * ONE).quantity(ONE).takerIsBuy(BoolFlag.TRUE).journalPosition(7_778);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int terminalRelease(final V3Rig r) {
        final TerminalReleaseEncoder e = new TerminalReleaseEncoder().wrapAndApplyHeader(r.buffer(), 0, r.header())
                .journalPosition(7_779).orderId(-5_011).userId(9).meTimestampUs(r.now);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    @Test
    public void v5MoneyTemplatesRefusedForEveryClass() {
        final V3Rig r = V3Rig.open();
        r.deposit(9, V3Rig.USD, 1_000 * ONE);
        r.deposit(10, V3Rig.BTC, 10 * ONE);
        final var hold = new com.openexchange.core.domain.commands.HoldCommand();
        hold.reset();
        hold.setOrderId(-5_011); // Outside the core's id space (a Hold naming orderId >= 1 is refused under v3)
        hold.setUserId(9);
        hold.setAssetId(V3Rig.USD);
        hold.setAmount(500 * ONE);
        r.engine.applyCommand(CoreEngine.CMD_HOLD, hold, r.now);
        final long bridge = r.openSession(21, SessionClass.BRIDGE);
        r.dispatch(bridge, register(r, SessionClass.BRIDGE));
        final long tool = r.openSession(22, SessionClass.TOOL);
        final long position = r.engine.getConsumePosition();
        final long usd = r.total(9, V3Rig.USD);
        final long locked = r.locked(9, V3Rig.USD);
        long refused = 0;
        for (final String who : new String[] {"BRIDGE", "TOOL", "TRUSTED"}) {
            for (final int t : new int[] {5, 33, 6}) {
                final int len = t == 5 ? settle(r) : t == 33 ? settleBatch(r) : terminalRelease(r);
                r.mark();
                switch (who) {
                    case "BRIDGE": r.dispatch(bridge, len); break;
                    case "TOOL": r.dispatch(tool, len); break;
                    default: r.dispatchTrusted(len); break;
                }
                final String what = who + " template " + t;
                final CoreEngineEvent.OrderReject rej = r.first(CoreEngineEvent.OrderReject.class);
                assertEquals(what + ": UNAUTHORIZED_CLASS", CoreRejectReason.UNAUTHORIZED_CLASS, rej.reason());
                assertEquals(what + ": names the template", t, rej.refTemplateId());
                assertEquals(what + ": nothing settled", 0, r.count(CoreEngineEvent.Settled.class));
                assertEquals(what + ": no balance moved", 0, r.count(CoreEngineEvent.Balance.class));
                assertEquals(what + ": counted", ++refused, r.engine.v5MoneyRefusedCount());
            }
        }
        assertEquals("consumePosition unchanged", position, r.engine.getConsumePosition());
        assertEquals("high-water unchanged", 0L, r.engine.getLastAppliedTradeId());
        assertEquals(usd, r.total(9, V3Rig.USD));
        assertEquals("the hold stands", locked, r.locked(9, V3Rig.USD));
    }

    /**
     * Before the genesis the legacy settle templates are refused the same way, for every authority: the 7.2 row 3 step
     * runs before the no-config step (5b), so the refusal is UNAUTHORIZED_CLASS and counted as legacy, and nothing moves.
     */
    @Test
    public void v5MoneyTemplatesRefusedForEveryClassBeforeTheGenesis() {
        final V3Rig r = V3Rig.preGenesis();
        final long bridge = r.openSession(21, SessionClass.BRIDGE);
        r.dispatch(bridge, register(r, SessionClass.BRIDGE));
        final long tool = r.openSession(22, SessionClass.TOOL);
        long refused = 0;
        for (final String who : new String[] {"BRIDGE", "TOOL", "TRUSTED"}) {
            for (final int t : new int[] {5, 33, 6}) {
                final int len = t == 5 ? settle(r) : t == 33 ? settleBatch(r) : terminalRelease(r);
                r.mark();
                switch (who) {
                    case "BRIDGE": r.dispatch(bridge, len); break;
                    case "TOOL": r.dispatch(tool, len); break;
                    default: r.dispatchTrusted(len); break;
                }
                final String what = "before the genesis, " + who + " template " + t;
                final CoreEngineEvent.OrderReject rej = r.first(CoreEngineEvent.OrderReject.class);
                assertEquals(what + ": UNAUTHORIZED_CLASS", CoreRejectReason.UNAUTHORIZED_CLASS, rej.reason());
                assertEquals(what + ": names the template", t, rej.refTemplateId());
                assertEquals(what + ": one reply only", 1, r.events().size());
                assertEquals(what + ": counted as legacy", ++refused, r.engine.v5MoneyRefusedCount());
            }
        }
        assertEquals("refused before the no-config step", 0L, r.demuxer.unconfiguredRefusedCount());
        assertEquals("nothing moved", null, r.engine.virginBreach());
        assertEquals(false, r.engine.configured());
    }

    @Test
    public void initTradeHighWaterRefused() {
        final V3Rig r = V3Rig.unbound();
        assertEquals("precondition: a virgin ledger", 0, r.engine.accountCount());
        final InitTradeHighWaterCommand c = new InitTradeHighWaterCommand();
        c.reset();
        c.setTradeId(100);
        c.setConsumePosition(5_000);
        r.engine.applyCommand(CoreEngine.CMD_INIT_HIGH_WATER, c, r.now);
        assertEquals("7.2 row 5: the primer would break tradeId density", 0L, r.engine.getLastAppliedTradeId());
        assertEquals(0L, r.engine.getConsumePosition());
    }

    // ----------------------------------------------------------------

    private static int holdFrame(final V3Rig r, final long user, final long order, final int asset, final long amount) {
        final com.openexchange.core.infrastructure.generated.HoldEncoder e = new com.openexchange.core.infrastructure.generated.HoldEncoder()
                .wrapAndApplyHeader(r.buffer(), 0, r.header()).correlationId(3_300 + order).orderId(order).userId(user).assetId(asset)
                .amount(amount).omsManagedRelease(BoolFlag.FALSE);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static int releaseFrame(final V3Rig r, final long user, final long order) {
        final com.openexchange.core.infrastructure.generated.ReleaseEncoder e = new com.openexchange.core.infrastructure.generated.ReleaseEncoder()
                .wrapAndApplyHeader(r.buffer(), 0, r.header()).orderId(order).userId(user).amount(-1L);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    private static com.openexchange.core.domain.commands.HoldCommand hold(final long user, final long order, final long amount) {
        final var h = new com.openexchange.core.domain.commands.HoldCommand();
        h.reset();
        h.setOrderId(order);
        h.setUserId(user);
        h.setAssetId(V3Rig.USD);
        h.setAmount(amount);
        return h;
    }

    @Test
    public void toolOrAdminHoldOrReleaseNamingACoreOrderIdIsRefused() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, V3Rig.USD, 10_000 * ONE);
        final long live = r.create(r.limit(1, 0, 100 * ONE, ONE));
        final long dead = r.create(r.limit(1, 0, 100 * ONE, ONE));
        r.outcome(dead, 0, V3Rig.KIND_CREATE, 1, 102, 0, false); // REJECTED: dead, its hold gone
        final long next = r.engine.getNextOrderId();
        final long tool = r.openSession(41, SessionClass.TOOL);
        final long admin = r.openSession(42, SessionClass.ADMIN);
        final long available = r.engine.account(1).available(V3Rig.USD);
        final long locked = r.locked(1, V3Rig.USD);
        long refused = 0;
        for (final long id : new long[] {dead, live, next, next + 5}) {
            for (final long who : new long[] {tool, admin, -1}) {
                r.mark();
                final int len = holdFrame(r, 1, id, V3Rig.USD, 50 * ONE);
                if (who < 0) {
                    r.dispatchTrusted(len);
                } else {
                    r.dispatch(who, len);
                }
                final CoreEngineEvent.OrderReject rej = r.first(CoreEngineEvent.OrderReject.class);
                assertEquals("Hold " + id + " from " + who, CoreRejectReason.UNAUTHORIZED_CLASS, rej.reason());
                assertEquals(3, rej.refTemplateId());
                assertEquals("no HoldAck", 0, r.count(CoreEngineEvent.HoldAck.class));
                assertEquals(++refused, r.engine.coreOrderHoldRefusedCount());
            }
        }
        assertEquals("balances unchanged", available, r.engine.account(1).available(V3Rig.USD));
        assertEquals(locked, r.locked(1, V3Rig.USD));
        // Release 4 naming a live core order: refused loudly (this supersedes the earlier counted no-op)
        for (final long who : new long[] {tool, admin, -1}) {
            r.mark();
            if (who < 0) {
                r.dispatchTrusted(releaseFrame(r, 1, live));
            } else {
                r.dispatch(who, releaseFrame(r, 1, live));
            }
            assertEquals(CoreRejectReason.UNAUTHORIZED_CLASS, r.first(CoreEngineEvent.OrderReject.class).reason());
            assertEquals(4, r.first(CoreEngineEvent.OrderReject.class).refTemplateId());
        }
        assertEquals(3L, r.engine.coreOrderReleaseRefusedCount());
        assertEquals("the live order's hold untouched", locked, r.locked(1, V3Rig.USD));
        // a create at nextOrderId gets a fresh hold of exactly its notional (nothing was topped up under its id)
        final long fresh = r.create(r.limit(1, 0, 100 * ONE, ONE));
        assertEquals(next, fresh);
        assertEquals(100 * ONE, r.engine.account(1).holdRemaining(fresh));
        // the engine API refuses with no reply
        r.mark();
        r.engine.applyCommand(CoreEngine.CMD_HOLD, hold(1, next + 9, 5 * ONE), r.now);
        assertEquals("no reply", 0, r.events().size());
        assertEquals(refused + 1, r.engine.coreOrderHoldRefusedCount());
        final var rel = new com.openexchange.core.domain.commands.ReleaseCommand();
        rel.reset();
        rel.setOrderId(live);
        rel.setUserId(1);
        rel.setAmount(-1);
        r.engine.applyCommand(CoreEngine.CMD_RELEASE, rel, r.now);
        assertEquals(0, r.events().size());
        assertEquals(4L, r.engine.coreOrderReleaseRefusedCount());
        // orderId 0 keeps today's handling
        r.mark();
        r.dispatchTrusted(holdFrame(r, 1, 0, V3Rig.USD, 5 * ONE));
        assertEquals("orderId 0: today's hold path", 1, r.count(CoreEngineEvent.HoldAck.class));
    }
}
