// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** In-process rig for the order engine tests: ledger + order engine + recording sink + a logical clock. */
final class OrderRig {

    static final long ONE = 100_000_000L; // 1.0 in 8dp
    static final int USD = 0;
    static final int BTC = 1;

    final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
    final RecordingCoreSink sink = new RecordingCoreSink();
    final OrderEngine orders;
    long now = 1_700_000_000_000L;
    /** The last journalSeq the ME fed this rig (1 = the FRESH record of the genesis bind); a CoreEngine feed entry takes the next. */
    long jseq = 1;
    private long nextRequest = 1;
    private int mark;

    /** A rig past its genesis: the genesis CoreConfig (behaviour 5) recorded and the ME feed bound; GLOBAL SUSPENDED. */
    OrderRig() {
        this(com.openexchange.core.determinism.V3Genesis.config(com.openexchange.core.determinism.V3Genesis.GENESIS_CONFIG_VERSION,
                com.openexchange.core.application.engine.config.CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION));
    }

    /** {@link #OrderRig()} with {@code genesis} as the genesis CoreConfig (its tables, tick, band and lot). */
    OrderRig(final com.openexchange.core.domain.commands.CoreConfigCommand genesis) {
        this(genesis, com.openexchange.core.determinism.V3Genesis.ME_CAPACITY);
    }

    /** {@link #OrderRig(com.openexchange.core.domain.commands.CoreConfigCommand)} bound by an ME with ledger capacity {@code meCapacity}. */
    OrderRig(final com.openexchange.core.domain.commands.CoreConfigCommand genesis, final long meCapacity) {
        engine.setEventSink(sink);
        orders = engine.orders();
        com.openexchange.core.determinism.V3Genesis.services(engine);
        engine.applyCoreConfig(genesis, now);
        com.openexchange.core.determinism.V3Genesis.boundRequests(engine, com.openexchange.core.determinism.V3Genesis.REMEMBERED);
        if (!engine.onMeEngineConfig(1L, 1L, com.openexchange.core.determinism.V3Genesis.GENESIS_ID,
                com.openexchange.core.determinism.V3Genesis.ME_CONFIG_VERSION, com.openexchange.core.determinism.V3Genesis.ME_BEHAVIOR,
                meCapacity, com.openexchange.core.determinism.V3Genesis.ME_MAX_WIRE,
                com.openexchange.core.domain.ConfigDecision.FRESH, now, id -> { })) {
            throw new IllegalStateException("OrderRig: the FRESH EngineConfig did not bind the feed");
        }
        com.openexchange.core.determinism.V3Genesis.boundUsersAndOrders(engine, com.openexchange.core.determinism.V3Genesis.USERS,
                com.openexchange.core.determinism.V3Genesis.openOrders(meCapacity));
        mark = sink.events().size(); // the genesis events are not the test's
    }

    /** A rig with the global gate OPEN (genesis is SUSPENDED). */
    static OrderRig open() {
        final OrderRig r = new OrderRig();
        r.engine.gate().clearAll(OrderEntryGate.GLOBAL);
        r.engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        return r;
    }

    /**
     * {@link #open()} bound by an ME with ledger capacity {@code meCapacity}: the capacity rule (3.5) suspends GLOBAL at
     * 80 % of it, so a test that keeps more than 3276 commands pending needs a larger ME.
     */
    static OrderRig openWithCapacity(final long meCapacity) {
        final OrderRig r = new OrderRig(com.openexchange.core.determinism.V3Genesis.config(
                com.openexchange.core.determinism.V3Genesis.GENESIS_CONFIG_VERSION,
                com.openexchange.core.application.engine.config.CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION), meCapacity);
        r.engine.gate().clearAll(OrderEntryGate.GLOBAL);
        r.engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        return r;
    }

    /** {@link #open()} with {@code genesis} as the genesis CoreConfig. */
    static OrderRig open(final com.openexchange.core.domain.commands.CoreConfigCommand genesis) {
        final OrderRig r = new OrderRig(genesis);
        r.engine.gate().clearAll(OrderEntryGate.GLOBAL);
        r.engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        return r;
    }

    void deposit(final long user, final int asset, final long amount) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(0);
        d.setUserId(user);
        d.setAssetId(asset);
        d.setAmount(amount);
        engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, now);
    }

    CreateOrderCommand limit(final long user, final int market, final int side, final long price, final long qty) {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.correlationId = 7_000 + nextRequest;
        c.userId = user;
        c.marketId = market;
        c.side = side;
        c.orderType = 0; // LIMIT
        c.timeInForce = 0; // GTC
        c.price = price;
        c.quantity = qty;
        c.requestIdHigh = 0xABCDL;
        c.requestIdLow = nextRequest++;
        return c;
    }

    CreateOrderCommand market(final long user, final int market, final int side, final long qty, final long budget) {
        final CreateOrderCommand c = limit(user, market, side, 0, qty);
        c.orderType = 1; // MARKET
        c.budget = budget;
        return c;
    }

    void create(final CreateOrderCommand c) {
        orders.applyCreate(c, now);
    }

    void cancel(final long user, final long orderId) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.correlationId = 9_000 + orderId;
        c.userId = user;
        c.orderId = orderId;
        c.requestIdHigh = 0xABCDL;
        c.requestIdLow = nextRequest++;
        orders.applyCancel(c, now);
    }

    RiskConfigSetCommand riskConfig(final int market, final long version) {
        final RiskConfigSetCommand c = new RiskConfigSetCommand();
        c.reset();
        c.correlationId = 5_000 + version;
        c.marketId = market;
        c.configVersion = version;
        c.minQuantity = 1;
        c.maxQuantity = Long.MAX_VALUE;
        c.minNotional = 0;
        c.maxNotional = Long.MAX_VALUE;
        c.priceCollarBps = 2_000;
        c.maxOrdersPerSec = 100;
        c.maxOrdersPerMin = 1_000;
        c.maxOpenOrders = 500;
        c.maxPositionPerMarket = Long.MAX_VALUE;
        c.marketBuySlippageBps = 500;
        return c;
    }

    void setRisk(final RiskConfigSetCommand c) {
        orders.applyRiskConfigSet(c, now);
    }

    void tick(final int market, final long bid, final long ask, final long version) {
        orders.applyMarketTick(market, version, bid, ask, 0L, 0L, com.openexchange.core.determinism.V3Genesis.GENESIS_ID, now);
    }

    /** Advance log time by {@code units} of cluster time (microseconds). */
    void advance(final long units) {
        now += units;
    }

    /** Advance log time by {@code ms} milliseconds (a duration the engine names in ms: a window, a TTL). */
    void advanceMs(final long ms) {
        now += ms * 1_000L;
    }

    void sweep() {
        engine.sweep(now);
    }

    void markNow() {
        mark = sink.events().size();
    }

    List<CoreEngineEvent> events() {
        return sink.events().subList(mark, sink.events().size());
    }

    <T extends CoreEngineEvent> T only(final Class<T> type) {
        final List<CoreEngineEvent> e = events();
        assertEquals("one event, got " + e, 1, e.size());
        assertTrue("expected " + type.getSimpleName() + " got " + e.get(0), type.isInstance(e.get(0)));
        return type.cast(e.get(0));
    }

    <T extends CoreEngineEvent> T first(final Class<T> type) {
        for (final CoreEngineEvent e : events()) {
            if (type.isInstance(e)) {
                return type.cast(e);
            }
        }
        throw new AssertionError("no " + type.getSimpleName() + " in " + events());
    }

    long count(final Class<? extends CoreEngineEvent> type) {
        return events().stream().filter(type::isInstance).count();
    }

    CoreEngineEvent.OrderReject reject() {
        return only(CoreEngineEvent.OrderReject.class);
    }

    long lastAcceptedOrderId() {
        return first(CoreEngineEvent.OrderAck.class).orderId();
    }
}
