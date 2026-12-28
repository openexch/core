// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.HoldPool;
import com.openexchange.core.domain.LedgerChanges;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.SettlementService;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.order.OrderEngine.SIDE_BUY;
import static com.openexchange.core.application.engine.order.OrderEngine.SIDE_SELL;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.catalog;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.image;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.restore;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Users whose per-asset and per-market arrays are narrower than the catalog. The live engine keeps the arrays of its old
 * users; its twin is restored from the live image after the catalog grew, so all its arrays have the full width.
 * Every command goes to both, and the images must stay equal.
 */
public class CatalogGrowthTest {
    private static final long BUYER = 11, SELLER = 12, IDLE = 13;
    private static final int NEW_ASSET = 3, NEW_MARKET = 4;
    private static final long PX = 5 * ONE;

    private final OrderRig r = OrderRig.open(catalog(3));
    private CoreEngine twin;
    private long feedSeq = 1; // 1 = the genesis bind

    /** Old users with balances, one of them with a live order, then one more asset and one market in the catalog. */
    private void grownCatalog() {
        r.deposit(BUYER, 0, 40 * ONE);
        r.deposit(SELLER, 1, 4 * ONE);
        r.deposit(IDLE, 2, 7 * ONE);
        r.create(r.limit(BUYER, 1, SIDE_BUY, PX, ONE));
        r.create(r.limit(IDLE, 1, SIDE_BUY, PX, ONE)); // refused: leaves a rate row without reservations
        final CoreConfigCommand old = r.engine.coreConfig().recorded();
        final CoreConfigCommand c = V3Genesis.config(old.configVersion + 1, 5);
        c.assets = Arrays.copyOf(old.assets, NEW_ASSET + 1);
        c.assets[NEW_ASSET] = new AssetDef(NEW_ASSET, "A3", 8);
        c.markets = Arrays.copyOf(old.markets, NEW_MARKET);
        c.markets[NEW_MARKET - 1] = new MarketDef(NEW_MARKET, "A3-A0", NEW_ASSET, 0, ONE / 2, ONE, 100 * ONE, ONE / 10);
        assertNull(CoreConfigStateMachine.catalogError(c));
        r.engine.coreConfig().apply(CoreConfigStateMachine.Decision.ACCEPT, c);
        r.orders.workingChanged(NEW_MARKET);
        assertEquals(3, r.engine.account(BUYER).assetCount());
        twin = restore(image(r.engine));
        assertEquals(4, twin.account(BUYER).assetCount());
        same();
    }

    private void same() {
        final byte[] live = image(r.engine);
        assertArrayEquals("array width reached the image", live, image(twin));
        assertArrayEquals(live, image(restore(live)));
        r.engine.verifyRestoredInvariants();
    }

    private void both(final Consumer<CoreEngine> command) {
        command.accept(r.engine);
        command.accept(twin);
        same();
    }

    private void deposit(final long user, final int asset, final long amount) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(user);
        d.setAssetId(asset);
        d.setAmount(amount);
        both(e -> e.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now));
    }

    private long create(final CreateOrderCommand c) {
        r.markNow();
        both(e -> e.orders().applyCreate(c, r.now));
        return r.lastAcceptedOrderId();
    }

    private void trade(final long id, final long buy, final long sell, final long quantity) {
        final long seq = ++feedSeq;
        both(e -> assertTrue(e.onMeTrade(seq, seq, id, NEW_MARKET, 100 + buy, BUYER, 100 + sell, SELLER, PX, quantity, true,
                r.now, buy, sell, V3Genesis.GENESIS_ID, r.now)));
    }

    private void cancel(final long user, final long order) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.userId = user;
        c.orderId = order;
        c.requestIdHigh = 0xCAFEL;
        c.requestIdLow = order;
        both(e -> e.orders().applyCancel(c, r.now));
        final long seq = ++feedSeq;
        both(e -> assertTrue(e.onMeTerminal(seq, seq, 100 + order, user, NEW_MARKET, 3, 255, r.now, order,
                V3Genesis.GENESIS_ID, r.now)));
        assertNull(r.orders.orders().get(order));
    }

    private void balance(final long user, final int asset, final long available, final long locked) {
        for (final CoreEngine e : new CoreEngine[] {r.engine, twin}) {
            assertEquals(available, e.account(user).available(asset));
            assertEquals(locked, e.account(user).locked(asset));
        }
    }

    private void position(final long user, final long expected) {
        assertEquals(expected, r.orders.user(user).position(NEW_MARKET));
        assertEquals(expected, twin.orders().user(user).position(NEW_MARKET));
    }

    @Test
    public void anOldUserReadsZeroInTheNewAssetAndMarketWithoutGrowing() {
        grownCatalog();
        final Account a = r.engine.account(BUYER);
        final UserRisk u = r.orders.user(BUYER);
        balance(BUYER, NEW_ASSET, 0, 0);
        position(BUYER, 0);
        assertEquals(Long.MAX_VALUE, a.headroom(NEW_ASSET));
        assertEquals(RejectReason.INSUFFICIENT_FUNDS, a.withdraw(NEW_ASSET, 1));
        assertEquals(RejectReason.INSUFFICIENT_FUNDS, a.hold(99, NEW_ASSET, 1));
        assertEquals(ONE, u.projected(NEW_MARKET, SIDE_BUY, ONE));
        assertTrue(u.withinLimit(NEW_MARKET, 0));
        assertThrows(IllegalStateException.class, () -> u.release(NEW_MARKET, SIDE_BUY, 1));
        assertEquals("a read never grows", 3, a.assetCount());
        same();
        // a tighter position limit reads every user's exposure in the new market
        both(e -> e.orders().applyRiskConfigSet(r.riskConfig(NEW_MARKET, 1), r.now));
        final var tighter = r.riskConfig(NEW_MARKET, 2);
        tighter.maxPositionPerMarket = ONE;
        r.markNow();
        both(e -> e.orders().applyRiskConfigSet(tighter, r.now));
        assertEquals(AdminResult.ACCEPTED, r.first(CoreEngineEvent.AdminAck.class).result());
        // a refused sell: no balance in the new asset
        r.markNow();
        final var sell = r.limit(BUYER, NEW_MARKET, SIDE_SELL, PX, ONE);
        both(e -> e.orders().applyCreate(sell, r.now));
        assertEquals(CoreRejectReason.INSUFFICIENT_FUNDS, r.reject().reason());
        balance(BUYER, 0, 35 * ONE, 5 * ONE);
    }

    @Test
    public void oldUsersHoldFillAndCancelInTheNewMarket() {
        grownCatalog();
        deposit(SELLER, NEW_ASSET, 4 * ONE);
        balance(SELLER, NEW_ASSET, 4 * ONE, 0);
        balance(SELLER, 1, 4 * ONE, 0);

        final long buy = create(r.limit(BUYER, NEW_MARKET, SIDE_BUY, PX, 3 * ONE));
        final long sell = create(r.limit(SELLER, NEW_MARKET, SIDE_SELL, PX, 2 * ONE));
        balance(BUYER, 0, 20 * ONE, 20 * ONE);
        balance(SELLER, NEW_ASSET, 2 * ONE, 2 * ONE);
        position(BUYER, 0);
        assertEquals("the hold is in the old asset", 3, r.engine.account(BUYER).assetCount());

        trade(1, buy, sell, ONE);
        assertEquals("the fill's credit grew it", 4, r.engine.account(BUYER).assetCount());
        balance(BUYER, 0, 20 * ONE, 15 * ONE);
        balance(BUYER, NEW_ASSET, ONE, 0);
        balance(SELLER, 0, 5 * ONE, 0);
        balance(SELLER, NEW_ASSET, 2 * ONE, ONE);
        position(BUYER, ONE);
        position(SELLER, -ONE);

        cancel(BUYER, buy);
        cancel(SELLER, sell);
        balance(BUYER, 0, 30 * ONE, 5 * ONE);
        balance(SELLER, NEW_ASSET, 3 * ONE, 0);
        position(BUYER, ONE);
        position(SELLER, -ONE);
        // the reservation of the order placed before the listing is untouched, those of the ended orders are gone
        for (final CoreEngine e : new CoreEngine[] {r.engine, twin}) {
            assertEquals(ONE, e.orders().user(BUYER).projected(1, SIDE_BUY, 0));
            assertEquals(ONE, e.orders().user(BUYER).projected(NEW_MARKET, SIDE_BUY, 0));
            assertEquals(-ONE, e.orders().user(SELLER).projected(NEW_MARKET, SIDE_SELL, 0));
        }
        assertEquals("an untouched account never grows", 3, r.engine.account(IDLE).assetCount());
        assertEquals(0, r.engine.getSettleFaultCount());
        assertEquals(0, r.orders.orderFaultCount());
    }

    /** The credit that grows an account is a change like any other: a page of what changed since names the user. */
    @Test
    public void aLedgerPageNamesAnOldUserWhoseFirstCreditInTheNewAssetGrewTheAccount() {
        grownCatalog();
        final long before = r.engine.getLogPosition() + 32;
        both(e -> e.setLogPosition(before));
        assertEquals(java.util.List.of(), changedSince(before));

        both(e -> e.setLogPosition(before + 32));
        deposit(IDLE, NEW_ASSET, 4 * ONE);
        assertEquals("grown in place", 4, r.engine.account(IDLE).assetCount());
        assertEquals("the user and his two assets", java.util.List.of(IDLE + " 2"), changedSince(before));

        both(e -> e.setLogPosition(before + 64));
        balance(BUYER, NEW_ASSET, 0, 0);
        assertEquals("a read is no change", java.util.List.of(), changedSince(before + 32));
    }

    /** The users of a ledger page with the number of their balances; the page's last event must count them. */
    private java.util.List<String> changedSince(final long position) {
        r.markNow();
        r.engine.requestLedgerPage(1L, position, 0L, 1_000);
        final java.util.List<String> users = r.events().stream().filter(e -> e instanceof CoreEngineEvent.LedgerUser)
                .map(e -> (CoreEngineEvent.LedgerUser) e).map(e -> e.userId() + " " + e.balances()).toList();
        assertEquals(users.size(), r.first(CoreEngineEvent.LedgerPageEnd.class).users());
        return users;
    }

    @Test
    public void growthKeepsEveryBalanceHoldPositionAndReservation() {
        final int[] width = {2};
        final Account a = new Account(1, () -> width[0], new LedgerChanges());
        a.deposit(0, 10);
        a.deposit(1, 20);
        a.hold(7, 1, 5);
        width[0] = 6;
        assertEquals(RejectReason.NONE, a.deposit(5, 3));
        assertEquals(6, a.assetCount());
        final long[][] expected = {{10, 0}, {15, 5}, {0, 0}, {0, 0}, {0, 0}, {3, 0}};
        for (int i = 0; i < expected.length; i++) {
            assertEquals(expected[i][0], a.available(i));
            assertEquals(expected[i][1], a.locked(i));
        }
        assertEquals(5, a.holdRemaining(7));

        width[0] = 2;
        final UserRisk u = new UserRisk(1, () -> width[0]);
        width[0] = 6;
        u.setPosition(1, -4);
        u.reserve(1, SIDE_BUY, 6);
        u.reserve(1, SIDE_SELL, 2);
        u.ensureMarket(5);
        assertEquals(-4, u.position(1));
        assertEquals(2, u.projected(1, SIDE_BUY, 0));
        assertEquals(-6, u.projected(1, SIDE_SELL, 0));
        for (int m = 2; m <= 5; m++) {
            assertEquals(0, u.projected(m, SIDE_BUY, 0));
            assertEquals(0, u.projected(m, SIDE_SELL, 0));
        }
    }

    @Test
    public void anIdOutsideTheCatalogThrowsAndNeverGrows() {
        final int[] width = {2};
        // the last catalog width is wider than any catalog may be: the limit of 64 stands on its own
        for (final int[] c : new int[][] {{3, 3}, {3, -1}, {3, Integer.MIN_VALUE}, {3, 64}, {1_000, 64}, {1_000, Integer.MAX_VALUE}}) {
            final int asset = c[1];
            width[0] = 2;
            final Account a = new Account(1, () -> width[0], new LedgerChanges());
            final Account other = new Account(2, () -> width[0], new LedgerChanges());
            a.deposit(0, 10);
            a.hold(7, 0, 4);
            width[0] = c[0];
            throwsOutOfBounds(() -> a.available(asset));
            throwsOutOfBounds(() -> a.locked(asset));
            throwsOutOfBounds(() -> a.deposit(asset, 1));
            throwsOutOfBounds(() -> a.withdraw(asset, 1));
            throwsOutOfBounds(() -> a.hold(8, asset, 1));
            throwsOutOfBounds(() -> a.settleCredit(asset, 1));
            throwsOutOfBounds(() -> a.restoreBalance(asset, 1, 0));
            throwsOutOfBounds(() -> a.restoreHold(8, asset, 1));
            throwsOutOfBounds(() -> new SettlementService().settle(a, other, 7, 8, asset, 0, 1, 1));
            assertEquals(2, a.assetCount());
            assertEquals(2, other.assetCount());
            assertEquals(6, a.available(0));
            assertEquals("no money moved before the throw", 4, a.locked(0));
            assertEquals(1, a.holdCount());
        }
        for (final int[] c : new int[][] {{3, 3}, {3, -1}, {3, Integer.MIN_VALUE}, {3, 65}, {1_000, 65}, {1_000, Integer.MAX_VALUE}}) {
            final int market = c[1];
            width[0] = 2;
            final UserRisk u = new UserRisk(1, () -> width[0]);
            width[0] = c[0];
            throwsOutOfBounds(() -> u.position(market));
            throwsOutOfBounds(() -> u.projected(market, SIDE_BUY, 1));
            throwsOutOfBounds(() -> u.setPosition(market, 1));
            throwsOutOfBounds(() -> u.reserve(market, SIDE_BUY, 1));
            throwsOutOfBounds(() -> u.ensureMarket(market));
        }
        // the highest ids of a full catalog are inside
        width[0] = 2;
        final Account a = new Account(1, () -> width[0], new LedgerChanges());
        final UserRisk u = new UserRisk(1, () -> width[0]);
        width[0] = 64;
        assertEquals(RejectReason.NONE, a.deposit(63, 1));
        assertEquals(1, a.available(63));
        width[0] = 65; // slot 0 is unused
        u.setPosition(64, 1);
        assertEquals(1, u.position(64));
    }

    private static void throwsOutOfBounds(final org.junit.function.ThrowingRunnable access) {
        assertThrows(IndexOutOfBoundsException.class, access);
    }

    @Test
    public void theMoneyAndRiskPathAllocatesNothingOnceGrown() {
        final int[] width = {2};
        final HoldPool pool = new HoldPool();
        pool.keepAtMost(100);
        final Account buyer = new Account(1, () -> width[0], new LedgerChanges(), pool);
        final Account seller = new Account(2, () -> width[0], new LedgerChanges(), pool);
        final UserRisk u = new UserRisk(1, () -> width[0]);
        width[0] = 6;
        final SettlementService settlement = new SettlementService();
        buyer.deposit(0, 1L << 40);
        seller.deposit(5, 1L << 40);
        cycle(buyer, seller, u, settlement, 20_000); // grows, fills the pools and compiles
        final var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long probe = Long.MAX_VALUE;
        for (int i = 0; i < 5; i++) {
            final long at = threads.getCurrentThreadAllocatedBytes();
            probe = Math.min(probe, threads.getCurrentThreadAllocatedBytes() - at);
        }
        final long before = threads.getCurrentThreadAllocatedBytes();
        cycle(buyer, seller, u, settlement, 1_000);
        assertEquals(0L, threads.getCurrentThreadAllocatedBytes() - before - probe);
    }

    /** Hold both sides under order ids Agrona's map keeps in place, fill half, release the rest. */
    private static void cycle(final Account buyer, final Account seller, final UserRisk u, final SettlementService s, final int n) {
        for (int i = 0; i < n; i++) {
            u.ensureMarket(4);
            buyer.hold(1, 0, 4);
            seller.hold(2, 5, 4);
            u.reserve(4, SIDE_BUY, 4);
            s.settle(buyer, seller, 1, 2, 5, 0, 2, 2);
            u.release(4, SIDE_BUY, 2);
            u.setPosition(4, u.position(4) + 2);
            buyer.release(1, -1);
            seller.release(2, -1);
            u.release(4, SIDE_BUY, 2);
        }
    }
}
