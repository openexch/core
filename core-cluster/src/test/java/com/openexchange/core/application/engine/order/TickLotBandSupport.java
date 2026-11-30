// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.CoreScenarioRunner;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;

import java.util.List;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Fixture for {@link TickLotBandAdmissionTest}: a genesis CoreConfig (behaviour 4) built from the compiled tables
 * with tick 0.5, band [10, 1000] and lot 0.1 on every market, and the structural-refusal check (no rate budget, no
 * stored request, no hold, no record). Package-private.
 */
final class TickLotBandSupport {

    static final int T_CORE_CONFIG = 70;
    static final int T_CREATE = 50;
    static final long TICK = ONE / 2;              // 0.5
    static final long MIN = 10 * ONE;              // 10
    static final long MAX = 1_000 * ONE;           // 1000
    static final long LOT = ONE / 10;              // 0.1
    static final long PX_OFF_TICK = 100 * ONE + 30_000_000L;  // 100.3
    static final long PX_ON_TICK = 100 * ONE + ONE / 2;       // 100.5
    static final long PX_BELOW_MIN = 5 * ONE;                 // 5
    static final long PX_ABOVE_MAX = 1_000 * ONE + ONE / 2;   // 1000.5 (on tick, above max)
    static final long QTY_OFF_LOT = 15_000_000L;              // 0.15
    static final long QTY_ON_LOT = 30_000_000L;               // 0.3

    private TickLotBandSupport() {
    }

    static CoreConfigCommand config(final long version, final long behavior, final long lot, final long corr) {
        return CoreScenarioRunner.coreConfigFor(version, behavior, TICK, MIN, MAX, lot, corr);
    }

    /** The genesis CoreConfig at behaviour 4 with tick 0.5, band [10, 1000] and {@code lot}. */
    static CoreConfigCommand genesis(final long lot) {
        return config(V3Genesis.GENESIS_CONFIG_VERSION, CoreConfigStateMachine.GENESIS_BEHAVIOR_VERSION, lot, 701);
    }

    /** A rig booted from {@link #genesis(long)}, GLOBAL open; the recorded tables are asserted. */
    static OrderRig open(final long lot) {
        final OrderRig r = OrderRig.open(genesis(lot));
        final CoreConfigCommand rec = r.engine.coreConfig().recorded();
        assertNotNull("precondition: the genesis CoreConfig is recorded", rec);
        assertEquals("precondition: behaviour 4", CoreConfigStateMachine.GENESIS_BEHAVIOR_VERSION, r.engine.coreConfig().behaviorVersion());
        assertEquals("precondition: tick 0.5 recorded", TICK, rec.markets[0].tickSize());
        assertEquals("precondition: lot recorded", lot, rec.markets[0].lotSize());
        return r;
    }

    /** {@link #open(long)} with lot 0.1; user 1 holds 100 000 USD, user 2 holds 100 BTC. */
    static OrderRig funded() {
        return funded(LOT);
    }

    static OrderRig funded(final long lot) {
        final OrderRig r = open(lot);
        r.deposit(1, USD, 100_000 * ONE);
        r.deposit(2, BTC, 100 * ONE);
        return r;
    }

    static CoreConfigStateMachine sm(final OrderRig r) {
        return r.engine.coreConfig();
    }

    /** Create and require admission: an OrderAck (not a replay), no OrderReject. Returns the orderId. */
    static long admit(final OrderRig r, final CreateOrderCommand c, final String what) {
        r.markNow();
        r.create(c);
        final List<CoreEngineEvent> e = r.events();
        for (final CoreEngineEvent ev : e) {
            assertFalse(what + ": admitted, never refused; got " + e, ev instanceof CoreEngineEvent.OrderReject);
        }
        final CoreEngineEvent.OrderAck ack = r.first(CoreEngineEvent.OrderAck.class);
        assertFalse(what + ": a fresh decision, not a requestId replay", ack.duplicate());
        assertNotNull(what + ": the admitted order has a live record", r.orders.orders().get(ack.orderId()));
        return ack.orderId();
    }

    /**
     * Contract 5: the tick, lot and band rules are checked right after the gate, so a refusal is structural: exactly one OrderReject
     * naming CreateOrder with {@code reason}; no rate budget consumed; no request stored; no hold; no record; the
     * orderId, request and dispatch counters do not move.
     */
    static void refuseStructurally(final OrderRig r, final CreateOrderCommand c, final CoreRejectReason reason,
                                   final String what) {
        final UserRisk before = r.orders.user(c.userId);
        final int sec = before == null ? 0 : before.secCount;
        final int min = before == null ? 0 : before.minCount;
        final int requests = r.orders.requests().countFor(c.userId);
        final long requestSeq = r.orders.requests().nextRequestSeq();
        final int orders = r.orders.orders().size();
        final long nextOrderId = r.engine.getNextOrderId();
        final long dispatchSeq = r.engine.getDispatchSeq();
        final Account a = r.engine.account(c.userId);
        final long usdLocked = a.locked(USD);
        final long btcLocked = a.locked(BTC);
        final int holds = a.holdCount();

        r.markNow();
        r.create(c);

        final List<CoreEngineEvent> e = r.events();
        assertEquals(what + ": exactly one OrderReject and nothing else, got " + e, 1, e.size());
        assertTrue(what + ": expected an OrderReject, got " + e.get(0), e.get(0) instanceof CoreEngineEvent.OrderReject);
        final CoreEngineEvent.OrderReject rej = (CoreEngineEvent.OrderReject) e.get(0);
        assertEquals(what + ": reason", reason, rej.reason());
        assertEquals(what + ": the reject names CreateOrder (50)", T_CREATE, rej.refTemplateId());
        assertEquals(what + ": user", c.userId, rej.userId());
        assertEquals(what + ": market", c.marketId, rej.marketId());
        final UserRisk after = r.orders.user(c.userId);
        assertEquals(what + ": structural, no per-second rate budget consumed", sec, after == null ? 0 : after.secCount);
        assertEquals(what + ": structural, no per-minute rate budget consumed", min, after == null ? 0 : after.minCount);
        assertNull(what + ": structural, the request is not stored", r.orders.requests().get(c.userId, c.requestIdHigh, c.requestIdLow));
        assertEquals(what + ": structural, the user's request count is unchanged", requests, r.orders.requests().countFor(c.userId));
        assertEquals(what + ": structural, no request sequence consumed", requestSeq, r.orders.requests().nextRequestSeq());
        assertEquals(what + ": no record", orders, r.orders.orders().size());
        assertEquals(what + ": no orderId consumed", nextOrderId, r.engine.getNextOrderId());
        assertEquals(what + ": no dispatch", dispatchSeq, r.engine.getDispatchSeq());
        assertEquals(what + ": no hold (USD locked unchanged)", usdLocked, a.locked(USD));
        assertEquals(what + ": no hold (BTC locked unchanged)", btcLocked, a.locked(BTC));
        assertEquals(what + ": no hold (hold count unchanged)", holds, a.holdCount());
        assertEquals(what + ": no hold under the would-be orderId", 0L, a.holdRemaining(nextOrderId));
    }

    /** {@code limit} with a chosen requestId low word (same high word as the rig's). */
    static CreateOrderCommand withRequestId(final CreateOrderCommand c, final long requestIdLow) {
        c.requestIdLow = requestIdLow;
        return c;
    }

    static long countContaining(final List<String> lines, final String needle) {
        return lines.stream().filter(l -> l.contains(needle)).count();
    }

    static long countContaining(final String text, final String needle) {
        long n = 0;
        int at = text.indexOf(needle);
        while (at >= 0) {
            n++;
            at = text.indexOf(needle, at + needle.length());
        }
        return n;
    }
}
