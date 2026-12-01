// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.InitTradeHighWaterCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * Engine-level tests for the v2 behaviour that the wire/golden suites do not isolate: the deposit and
 * withdraw acks (with the correlationId echo), the refused {@code InitTradeHighWater} primer, and the read-only
 * snapshot queries, on an engine past its behaviour-4 genesis. Uses the in-process {@link RecordingCoreSink} so
 * the exact emitted event stream (order + values) is asserted.
 */
public class CoreEngineTest {

    private static final int USD = Asset.USD.id(); // 0
    private static final int BTC = Asset.BTC.id(); // 1
    private static final long TS = 1000L;

    private CoreEngine engine;
    private RecordingCoreSink sink;

    /** An engine past its genesis (behaviour 4 recorded, feed bound, GLOBAL open); the genesis events are not recorded. */
    private void newEngine() {
        engine = new CoreEngine(com.openexchange.core.TestClusterTime.MS);
        engine.setEventSink(new RecordingCoreSink());
        V3Genesis.boot(engine, TS);
        engine.gate().clearAll(OrderEntryGate.GLOBAL);
        sink = new RecordingCoreSink();
        engine.setEventSink(sink);
    }

    // ---- deposit / withdraw acks with correlationId echo ----

    @Test
    public void depositEmitsDepositAckThenBalanceWithCorrelationIdEchoed() {
        newEngine();
        deposit(42L, 100, USD, FixedPoint.fromDouble(1000.0));
        assertEquals(""
                + "DEPOSITACK corr=42 u=100 asset=0 amt=100000000000 newAvail=100000000000\n"
                + "BALANCE u=100 asset=0 avail=100000000000 locked=0\n", sink.render());
    }

    @Test
    public void withdrawAcceptedEmitsWithdrawAckThenBalance() {
        newEngine();
        deposit(0L, 100, USD, FixedPoint.fromDouble(1000.0));
        withdraw(7L, 100, USD, FixedPoint.fromDouble(300.0));
        assertEquals(""
                + "DEPOSITACK corr=0 u=100 asset=0 amt=100000000000 newAvail=100000000000\n"
                + "BALANCE u=100 asset=0 avail=100000000000 locked=0\n"
                + "WITHDRAWACK corr=7 u=100 asset=0 amt=30000000000 newAvail=70000000000\n"
                + "BALANCE u=100 asset=0 avail=70000000000 locked=0\n", sink.render());
    }

    @Test
    public void withdrawRejectedEmitsWithdrawRejectWithCorrelationId() {
        newEngine();
        deposit(0L, 100, USD, FixedPoint.fromDouble(100.0));
        withdraw(9L, 100, USD, FixedPoint.fromDouble(500.0)); // overdraft
        assertEquals(""
                + "DEPOSITACK corr=0 u=100 asset=0 amt=10000000000 newAvail=10000000000\n"
                + "BALANCE u=100 asset=0 avail=10000000000 locked=0\n"
                + "WITHDRAWREJECT corr=9 u=100 asset=0 amt=50000000000 reason=INSUFFICIENT_FUNDS\n",
                sink.render());
    }

    /**
     * A deposit that would take an account's total (available + locked) past Long.MAX_VALUE is refused BALANCE_OVERFLOW
     * before anything moves, and a held amount counts toward that total (the old corpus scenario deposit_overflow_rejected,
     * past the genesis with the ledger's own hold external).
     */
    @Test
    public void aDepositPastTheAccountsHeadroomIsRefusedBalanceOverflow() {
        newEngine();
        final long big = FixedPoint.fromDouble(92233720368.0);
        deposit(0L, 1, USD, big);
        deposit(0L, 1, USD, big);
        final com.openexchange.core.domain.commands.HoldCommand h = new com.openexchange.core.domain.commands.HoldCommand();
        h.reset();
        h.setOrderId(-1);
        h.setUserId(1);
        h.setAssetId(USD);
        h.setAmount(FixedPoint.fromDouble(1000.0));
        engine.applyCommand(CoreEngine.CMD_HOLD, h, TS);
        deposit(0L, 1, USD, FixedPoint.fromDouble(1.0)); // the held amount still counts: over by the headroom
        final com.openexchange.core.domain.commands.ReleaseCommand r = new com.openexchange.core.domain.commands.ReleaseCommand();
        r.reset();
        r.setOrderId(-1);
        r.setUserId(1);
        r.setAmount(-1);
        engine.applyCommand(CoreEngine.CMD_RELEASE, r, TS);
        assertEquals(""
                + "DEPOSITACK corr=0 u=1 asset=0 amt=9223372036800000000 newAvail=9223372036800000000\n"
                + "BALANCE u=1 asset=0 avail=9223372036800000000 locked=0\n"
                + "DEPOSITREJECT corr=0 u=1 asset=0 amt=9223372036800000000 reason=BALANCE_OVERFLOW\n"
                + "HOLDACK corr=0 order=-1 u=1 asset=0 amt=100000000000\n"
                + "BALANCE u=1 asset=0 avail=9223371936800000000 locked=100000000000\n"
                + "DEPOSITREJECT corr=0 u=1 asset=0 amt=100000000 reason=BALANCE_OVERFLOW\n"
                + "BALANCE u=1 asset=0 avail=9223372036800000000 locked=0\n", sink.render());
        assertEquals("nothing moved past the first deposit", big, engine.account(1).available(USD));
    }

    // ---- InitTradeHighWater cutover primer ----

    @Test
    public void initHighWaterIsRefusedOnAVirginLedgerAndAfterADeposit() {
        // behaviour 4 serves no cutover primer: the trade high-water comes from the ME feed only
        newEngine();
        final long consumed = engine.getConsumePosition(); // the genesis bind's feed position
        initHighWater(500L, 12345L);
        assertEquals("refused on a virgin ledger: high-water untouched", 0L, engine.getLastAppliedTradeId());
        assertEquals("refused: consumePosition untouched", consumed, engine.getConsumePosition());
        assertEquals("a refused primer emits no egress", "", sink.render());
        deposit(0L, 100, USD, FixedPoint.fromDouble(1.0));
        initHighWater(999L, 88888L);
        assertEquals("refused after a deposit: high-water untouched", 0L, engine.getLastAppliedTradeId());
        assertEquals("refused: consumePosition untouched", consumed, engine.getConsumePosition());
    }

    // ---- snapshot queries ----

    @Test
    public void balanceSnapshotStreamsNonZeroEntriesSortedByUserThenEnd() {
        newEngine();
        deposit(0L, 100, USD, FixedPoint.fromDouble(1000.0));
        deposit(0L, 200, BTC, FixedPoint.fromDouble(2.0));
        order(100, 0, FixedPoint.fromDouble(600.0), FixedPoint.fromDouble(1.0)); // BUY 1 @ 600: holds 600 USD
        order(200, 1, FixedPoint.fromDouble(100.0), FixedPoint.fromDouble(0.5)); // SELL 0.5 @ 100: holds 0.5 BTC
        sink.reset();

        engine.requestBalanceSnapshot(777L);
        assertEquals(""
                + "BALANCE u=100 asset=0 avail=40000000000 locked=60000000000\n"
                + "BALANCE u=200 asset=1 avail=150000000 locked=50000000\n"
                + "BALSNAPEND corr=777 count=2\n", sink.render());
    }

    @Test
    public void holdSnapshotStreamsEntriesSortedByUserThenOrderThenEnd() {
        newEngine();
        deposit(0L, 100, USD, FixedPoint.fromDouble(1000.0));
        deposit(0L, 200, BTC, FixedPoint.fromDouble(2.0));
        // the holds are the core orders' own (orderIds 1, 2, 3 in admission order); u=200 is admitted first
        order(200, 1, FixedPoint.fromDouble(100.0), FixedPoint.fromDouble(0.5)); // order 1: 0.5 BTC
        order(100, 0, FixedPoint.fromDouble(100.0), FixedPoint.fromDouble(2.0)); // order 2: 200 USD
        order(100, 0, FixedPoint.fromDouble(100.0), FixedPoint.fromDouble(1.0)); // order 3: 100 USD
        sink.reset();

        engine.requestHoldSnapshot(888L);
        assertEquals(""
                + "HOLDSNAPENTRY order=2 u=100 asset=0 remaining=20000000000\n"
                + "HOLDSNAPENTRY order=3 u=100 asset=0 remaining=10000000000\n"
                + "HOLDSNAPENTRY order=1 u=200 asset=1 remaining=50000000\n"
                + "HOLDSNAPEND corr=888 count=3\n", sink.render());
    }

    @Test
    public void emptyLedgerSnapshotsEmitOnlyTheEndMarker() {
        newEngine();
        engine.requestBalanceSnapshot(1L);
        engine.requestHoldSnapshot(2L);
        assertEquals(""
                + "BALSNAPEND corr=1 count=0\n"
                + "HOLDSNAPEND corr=2 count=0\n", sink.render());
    }

    // ---- command builders ----

    private void deposit(long corr, long userId, int assetId, long amount) {
        DepositCommand c = new DepositCommand();
        c.setCorrelationId(corr);
        c.setUserId(userId);
        c.setAssetId(assetId);
        c.setAmount(amount);
        engine.applyCommand(CoreEngine.CMD_DEPOSIT, c, TS);
    }

    private void withdraw(long corr, long userId, int assetId, long amount) {
        WithdrawCommand c = new WithdrawCommand();
        c.setCorrelationId(corr);
        c.setUserId(userId);
        c.setAssetId(assetId);
        c.setAmount(amount);
        engine.applyCommand(CoreEngine.CMD_WITHDRAW, c, TS);
    }

    private long nextRequest = 1;

    /** A GTC LIMIT order of {@code userId} on market 1 (BTC-USD); its hold is the order's own. */
    private void order(long userId, int side, long price, long qty) {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.userId = userId;
        c.marketId = 1;
        c.side = side;
        c.price = price;
        c.quantity = qty;
        c.requestIdHigh = 0xC0DEL;
        c.requestIdLow = nextRequest++;
        engine.orders().applyCreate(c, TS);
    }

    private void initHighWater(long tradeId, long consumePosition) {
        InitTradeHighWaterCommand c = new InitTradeHighWaterCommand();
        c.setTradeId(tradeId);
        c.setConsumePosition(consumePosition);
        engine.applyCommand(CoreEngine.CMD_INIT_HIGH_WATER, c, TS);
    }
}
