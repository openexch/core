// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.UserBalancesDecoder;
import com.openexchange.core.infrastructure.metrics.CoreMetricsBody;
import com.openexchange.core.infrastructure.metrics.CoreNodeMetrics;
import com.openexchange.core.infrastructure.metrics.OrderEngineMetrics;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.*;
import static org.junit.Assert.*;

public class RecordedCatalogTest {
    private static final long PX = 12 * ONE;
    private static final long LOT = ONE / 10;

    /** The last market quotes an asset outside the behaviour-4 ledger and its base is asset zero. */
    static CoreConfigCommand catalog(final int size) {
        final CoreConfigCommand c = V3Genesis.config(1, 5);
        c.assets = new AssetDef[size];
        c.markets = new MarketDef[size];
        for (int i = 0; i < size; i++) {
            c.assets[i] = new AssetDef(i, "A" + i, 8);
            final int base = (i + 1) % size;
            c.markets[i] = new MarketDef(i + 1, "A" + base + "-A" + i, base, i, ONE / 2, ONE, 100 * ONE, LOT);
        }
        return c;
    }

    static byte[] image(final CoreEngine engine) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(engine, b);
        return Arrays.copyOf(b.byteArray(), length);
    }

    static CoreEngine restore(final byte[] bytes) {
        final CoreEngine e = new CoreEngine(TestClusterTime.US);
        e.setEventSink(new RecordingCoreSink());
        e.setConfigFailFast(() -> { throw new AssertionError(e.coreConfig().crossCheck()); });
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(bytes), 0, bytes.length, e);
        e.verifyRestoredInvariants();
        return e;
    }

    @Test
    public void catalogControlsBothLegsOfARealFillBeforeAndAfterRecovery() {
        final CoreConfigCommand c = catalog(8);
        Collections.reverse(Arrays.asList(c.assets));
        Collections.reverse(Arrays.asList(c.markets));
        final OrderRig r = OrderRig.open(c);
        assertNull(r.engine.coreConfig().crossCheck());
        assertEquals("A0-A7", r.engine.configReport().symbol(7));
        assertArrayEquals(image(OrderRig.open(catalog(8)).engine), image(r.engine));
        assertEquals(DUPLICATE, r.engine.coreConfig().decide(catalog(8)));

        r.deposit(11, 7, 40 * ONE);
        r.deposit(12, 0, 4 * ONE);
        r.create(r.limit(11, 8, 0, PX, 2 * ONE));
        r.create(r.limit(12, 8, 1, PX, 2 * ONE));
        assertEquals(7, r.engine.account(11).holdAssetId(1));
        assertEquals(0, r.engine.account(12).holdAssetId(2));
        assertEquals(2 * PX, r.engine.account(11).locked(7));
        assertEquals(2 * ONE, r.engine.account(12).locked(0));
        assertEquals(8, r.first(CoreEngineEvent.MeDispatch.class).marketId());

        final byte[] before = image(r.engine);
        assertEquals(BalanceSnapshotCodec.LAYOUT_V10_TAG, new UnsafeBuffer(before).getLong(0));
        final CoreEngine restored = restore(before);
        assertArrayEquals(before, image(restored));
        for (final CoreEngine e : new CoreEngine[] {r.engine, restored}) {
            assertTrue(e.onMeTrade(2, 2, 1, 8, 101, 11, 102, 12, PX, ONE, true,
                    r.now, 1, 2, V3Genesis.GENESIS_ID, r.now));
            assertEquals(ONE, e.account(11).available(0));
            assertEquals(PX, e.account(12).available(7));
            assertEquals(PX, e.account(11).locked(7));
            assertEquals(ONE, e.account(12).locked(0));
            assertEquals(ONE, e.orders().user(11).position[8]);
            assertEquals(-ONE, e.orders().user(12).position[8]);
            e.verifyRestoredInvariants();
        }
        assertArrayEquals(image(r.engine), image(restored));
        assertArrayEquals(image(restored), image(restore(image(restored))));
    }

    @Test
    public void aRequestIdCannotReplayTheOppositeMoneyOperationEvenAcrossRestore() {
        for (boolean depositFirst : new boolean[] {true, false}) {
            OrderRig r = OrderRig.open(catalog(8));
            r.engine.setMoneyJournalEnabled(true);
            r.deposit(11, 7, 3 * ONE);
            var d = new DepositCommand();
            d.setUserId(11);
            d.setAssetId(7);
            d.setAmount(ONE);
            d.setRequestIdLow(42);
            var w = new WithdrawCommand();
            w.setUserId(11);
            w.setAssetId(7);
            w.setAmount(ONE);
            w.setRequestIdLow(42);
            if (depositFirst) {
                r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
            } else {
                r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
            }
            final byte[] accepted = image(r.engine);
            for (CoreEngine e : new CoreEngine[] {r.engine, restore(accepted)}) {
                var replies = new RecordingCoreSink();
                e.setEventSink(replies);
                if (depositFirst) {
                    e.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
                    var reject = (CoreEngineEvent.WithdrawReject) replies.events().getLast();
                    assertEquals(RejectReason.REQUEST_ID_MISMATCH, reject.reason());
                    e.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
                    assertTrue(((CoreEngineEvent.DepositAck) replies.events().getLast()).duplicate());
                } else {
                    e.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
                    var reject = (CoreEngineEvent.DepositReject) replies.events().getLast();
                    assertEquals(RejectReason.REQUEST_ID_MISMATCH, reject.reason());
                    e.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
                    assertTrue(((CoreEngineEvent.WithdrawAck) replies.events().getLast()).duplicate());
                }
                assertEquals(2, e.getJournalSeq());
                assertEquals((depositFirst ? 4 : 2) * ONE, e.account(11).available(7));
                assertArrayEquals(accepted, image(e));
            }
        }
    }

    @Test
    public void icebergDisplayMustBeAWholeLotBeforeAnyHoldOrDispatch() {
        var config = catalog(8);
        config.markets[7] = new MarketDef(8, "A0-A7", 0, 7, 1, 1, 10, ONE);
        var r = OrderRig.open(config);
        r.deposit(11, 7, ONE);
        var iceberg = r.limit(11, 8, OrderEngine.SIDE_BUY, 1, 2 * ONE);
        iceberg.orderType = OrderEngine.TYPE_ICEBERG;
        iceberg.displayQty = ONE / 2;
        r.markNow();
        r.create(iceberg);
        assertEquals(CoreRejectReason.QTY_OFF_LOT, r.only(CoreEngineEvent.OrderReject.class).reason());
        assertEquals(0, r.engine.account(11).holdCount());
        assertNull(r.orders.requests().get(11, iceberg.requestIdHigh, iceberg.requestIdLow));
        iceberg.displayQty = ONE;
        r.markNow();
        r.create(iceberg);
        assertEquals(ONE, r.first(CoreEngineEvent.MeDispatch.class).quantity());
        assertEquals(2, r.engine.account(11).locked(7));
        assertArrayEquals(image(r.engine), image(restore(image(r.engine))));
    }

    @Test
    public void equalHoldTotalsCannotHideAnAssetSwapOnRestore() {
        var r = OrderRig.open(catalog(8));
        r.deposit(11, 7, PX);
        r.deposit(11, 6, PX);
        r.create(r.limit(11, 8, OrderEngine.SIDE_BUY, PX, ONE));
        r.create(r.limit(11, 7, OrderEngine.SIDE_BUY, PX, ONE));
        var account = r.engine.account(11);
        assertEquals(PX, account.holdRemaining(1));
        assertEquals(PX, account.holdRemaining(2));
        account.restoreHold(1, 6, PX);
        account.restoreHold(2, 7, PX);
        assertThrows(IllegalStateException.class, () -> restore(image(r.engine)));
    }

    @Test
    public void catalogKeepsCheckedRiskAndLimitsUntilTheFirstOpen() {
        final OrderRig r = new OrderRig(catalog(8));
        assertTrue(r.engine.catalogGenesisHeld());
        r.setRisk(r.riskConfig(8, 1));
        r.engine.applyCoreLimitsSet(1L, 1L, 60_000L, 64, 1024, r.now);
        final var replacement = r.riskConfig(8, 2);
        replacement.maxOpenOrders++;
        r.setRisk(replacement);
        r.engine.applyCoreLimitsSet(2L, 2L, 60_000L, 65, 1024, r.now);
        assertEquals(1, r.engine.orders().market(8).configVersion);
        assertEquals(1, r.engine.limits().version());
        assertTrue(restore(image(r.engine)).catalogGenesisHeld());
        r.engine.applyOrderEntryGate(3, 0, GateState.OPEN, GateReason.ADMIN, r.now);
        assertFalse(r.engine.catalogGenesisHeld());
        r.engine.applyOrderEntryGate(4, 0, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        r.setRisk(replacement);
        r.engine.applyCoreLimitsSet(5L, 2L, 60_000L, 65, 1024, r.now);
        assertEquals(2, r.engine.orders().market(8).configVersion);
        assertEquals(2, r.engine.limits().version());
    }

    @Test
    public void riskAndGatesNeverReachUndeclaredMarkets() {
        final OrderRig r = OrderRig.open(catalog(8));
        r.deposit(1, 7, 100 * ONE);
        r.engine.applyOrderEntryGate(1, 8, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        r.markNow();
        r.create(r.limit(1, 8, 0, PX, ONE));
        assertEquals(CoreRejectReason.GATE_CLOSED, r.reject().reason());
        assertFalse(restore(image(r.engine)).gate().admits(8));
        r.engine.applyOrderEntryGate(2, 8, GateState.OPEN, GateReason.ADMIN, r.now);
        r.markNow();
        r.create(r.limit(1, 8, 0, PX + 1, ONE));
        assertEquals(CoreRejectReason.PRICE_OFF_TICK, r.reject().reason());
        r.markNow();
        r.create(r.limit(1, 8, 0, PX, ONE + 1));
        assertEquals(CoreRejectReason.QTY_OFF_LOT, r.reject().reason());
        r.setRisk(r.riskConfig(8, 1));
        r.tick(8, PX - ONE, PX, 3);
        final CoreEngine e = restore(image(r.engine));
        assertEquals(1, e.orders().market(8).configVersion);
        assertEquals(3, e.orders().market(8).bookVersion);
        final String metrics = new CoreMetricsBody(new CoreNodeMetrics()).include(OrderEngineMetrics.of(e.metricsView())).render();
        assertTrue(metrics.contains("core_market_book_version{market=\"8\"} 3"));
        assertFalse(metrics.contains("market=\"9\""));

        final OrderRig small = OrderRig.open(catalog(2));
        assertFalse(small.engine.gate().admits(3));
        small.create(small.limit(1, 3, 0, PX, ONE));
        assertEquals(CoreRejectReason.UNKNOWN_MARKET, small.reject().reason());
        small.deposit(1, 2, ONE);
        assertNull(small.engine.account(1));
        assertEquals(2, restore(image(small.engine)).coreConfig().assetCount());
    }

    @Test
    public void wireCarriesTheHighestAssetAndMarket() {
        final OrderRig r = OrderRig.open(catalog(64));
        final CoreSbeDemuxer demux = new CoreSbeDemuxer(r.engine);
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final DepositEncoder deposit = new DepositEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder())
                .correlationId(1).userId(42).assetId(63).amount(ONE).requestIdHigh(1).requestIdLow(1);
        demux.dispatchTrusted(b, 0, MessageHeaderEncoder.ENCODED_LENGTH + deposit.encodedLength(), r.now);
        assertEquals(ONE, r.engine.account(42).available(63));
        deposit.assetId(64);
        demux.dispatchTrusted(b, 0, MessageHeaderEncoder.ENCODED_LENGTH + deposit.encodedLength(), r.now);
        assertEquals(1, demux.decodeRejectCount());

        final int[] length = new int[1];
        r.engine.setEventSink(new CoreEventPublisher((buffer, offset, size, channel, routing) -> {
            length[0] = size;
            b.putBytes(0, buffer, offset, size);
        }, () -> true));
        r.engine.requestCoreConfig(2);
        assertEquals(7_435, length[0]);
        r.engine.requestUserBalances(3, 42);
        final var lines = new UserBalancesDecoder().wrapAndApplyHeader(b, 0, new MessageHeaderDecoder()).balances();
        assertEquals(1, lines.count());
        assertEquals(63, lines.next().assetId());
    }

    private static void refuses(final Consumer<CoreConfigCommand> change) {
        final CoreConfigCommand c = catalog(8);
        change.accept(c);
        assertEquals(INVALID, new CoreConfigStateMachine().decide(c));
    }

    @Test
    public void invalidCatalogsNeverInstallAndTheTableIsImmutable() {
        refuses(c -> c.maxWireVersion = 13);
        refuses(c -> c.assets = new AssetDef[65]);
        refuses(c -> c.markets = new MarketDef[65]);
        refuses(c -> c.markets = new MarketDef[0]);
        refuses(c -> c.assets[0] = new AssetDef(8, "A0", 8));
        refuses(c -> c.assets[0] = new AssetDef(0, "A1", 8));
        refuses(c -> c.assets[0] = new AssetDef(0, "A0", 2));
        refuses(c -> c.markets[0] = new MarketDef(1, "A1-A0", 1, 0, 1, 1, 2, 0));
        refuses(c -> c.markets[0] = new MarketDef(1, "A1-A0", 1, 0, 1, 1, Long.MAX_VALUE, 1));
        refuses(c -> c.markets[0] = new MarketDef(1, "A1-A2", 1, 0, 1, 1, 2, 1));
        refuses(c -> c.markets[0] = new MarketDef(1, "A2-A1", 2, 1, 1, 1, 2, 1));
        refuses(c -> c.markets[0] = new MarketDef(9, "A1-A0", 1, 0, 1, 1, 2, 1));
        final CoreConfigStateMachine sm = new CoreConfigStateMachine();
        final CoreConfigCommand c = catalog(8);
        sm.apply(sm.decide(c), c);
        c.configVersion++;
        c.markets[0] = new MarketDef(1, "A1-A0", 1, 0, 1, 1, 2, 1);
        assertEquals(INVALID, sm.decide(c));
        assertEquals(LOT, sm.market(1).lotSize());
    }

    /** The smallest trade of a market is one lot at the minimum price; it must be worth at least one raw quote unit. */
    @Test
    public void aMarketWhoseSmallestTradeIsWorthZeroQuoteIsNeverRecorded() {
        refuses(c -> c.markets[0] = new MarketDef(1, "A1-A0", 1, 0, 1, 1, 100, ONE - 1));
        refuses(c -> c.markets[7] = new MarketDef(8, "A0-A7", 0, 7, 1, ONE - 1, ONE, 1));
        // exactly one raw unit is accepted, from either side
        for (final MarketDef m : new MarketDef[] {new MarketDef(1, "A1-A0", 1, 0, 1, 1, 100, ONE),
                new MarketDef(1, "A1-A0", 1, 0, 1, ONE, 2 * ONE, 1)}) {
            final CoreConfigCommand c = catalog(8);
            c.markets[0] = m;
            assertEquals(ADOPT, new CoreConfigStateMachine().decide(c));
        }
        // an unrepresentable notional is not zero (an order that large is refused by its own notional check)
        final CoreConfigCommand big = catalog(8);
        big.markets[0] = new MarketDef(1, "A1-A0", 1, 0, ONE, 1_000 * ONE, 2_000 * ONE, Long.MAX_VALUE);
        assertEquals(ADOPT, new CoreConfigStateMachine().decide(big));
    }

    @Test
    public void catalogAndAccountWidthsAreCheckedBeforeRestoringHoldOrPositionState() {
        final OrderRig r = OrderRig.open(catalog(8));
        r.deposit(1, 7, 100 * ONE);
        final byte[] bytes = image(r.engine);
        final UnsafeBuffer b = new UnsafeBuffer(bytes);
        final int catalogHeader = BalanceSnapshotCodec.UNIT_OFFSET + 1 + 4;
        assertEquals(BalanceSnapshotCodec.SECTION_CATALOG, b.getShort(catalogHeader));
        final int accountsHeader = catalogHeader + 6 + b.getInt(catalogHeader + 2);
        assertEquals(BalanceSnapshotCodec.SECTION_ACCOUNTS, b.getShort(accountsHeader));
        b.putInt(accountsHeader + 6 + 4 + 8, 6);
        assertThrows(IllegalStateException.class, () -> restore(bytes));
        b.putInt(accountsHeader + 6 + 4 + 8, 8);
        b.putShort(catalogHeader, BalanceSnapshotCodec.SECTION_CORE_CONFIG);
        assertThrows(IllegalStateException.class, () -> restore(bytes));
    }
}
