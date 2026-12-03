// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.domain.FixedPoint;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The core-specific correctness gate: money is conserved and fully accounted, on top of determinism.
 *
 * <p>Two kinds of check:</p>
 * <ul>
 *   <li><b>Structural invariants</b> (hold for <em>any</em> engine state): no negative balances, and
 *       for every (account, asset) {@code locked == Σ remaining} over that asset's open holds.
 *       Asserted at the end of every scenario in the determinism corpus.</li>
 *   <li><b>Conservation</b>: DEPOSIT/WITHDRAW move a per-asset total by exactly their amount; HOLD,
 *       RELEASE, and a trade's settlement never change a per-asset total (money is moved, never created/destroyed).</li>
 * </ul>
 *
 * <p>Behaviour 4: every case runs past the genesis ({@code V3GENESIS}); a hold of the ledger's own is external (a
 * negative orderId, the core owns {@code >= 1}); a settlement is a trade between two core orders, journalled by the ME
 * in the bound epoch at the exactly-next journalSeq.</p>
 */
public class ConservationInvariantTest {

    private static final int N = Asset.count();

    // ---- structural invariant across the whole determinism corpus ----

    @Test
    public void structuralInvariantsHoldAcrossCorpus() throws IOException {
        Path dir = Path.of("src", "test", "resources", "determinism");
        try (Stream<Path> s = Files.list(dir)) {
            List<Path> scenarios = s.filter(p -> p.toString().endsWith(".scenario")).sorted().toList();
            assertTrue("corpus must not be empty", !scenarios.isEmpty());
            for (Path p : scenarios) {
                CoreScenarioRunner r = CoreScenarioRunner.newRunner();
                r.execAll(Files.readAllLines(p));
                assertStructural(r.engine(), p.getFileName().toString());
            }
        }
    }

    // ---- conservation of external flow and internal moves ----

    @Test
    public void depositsAndWithdrawalsMoveTotalsExactly() {
        CoreScenarioRunner r = CoreScenarioRunner.newRunner();
        r.execAll(List.of(
                "V3GENESIS",
                "DEPOSIT u=1 asset=0 amt=1000.0",
                "DEPOSIT u=2 asset=1 amt=5.0",
                "WITHDRAW u=1 asset=0 amt=200.0"));
        long[] total = perAssetTotal(r.engine());
        assertEquals(FixedPoint.fromDouble(800.0), total[Asset.USD.id()]);
        assertEquals(FixedPoint.fromDouble(5.0), total[Asset.BTC.id()]);
        assertStructural(r.engine(), "deposit/withdraw");
    }

    @Test
    public void holdDoesNotChangePerAssetTotal() {
        CoreScenarioRunner r = CoreScenarioRunner.newRunner();
        r.execAll(List.of("V3GENESIS", "GATE market=0 open=1", "DEPOSIT u=1 asset=0 amt=1000.0"));
        long[] before = perAssetTotal(r.engine());
        assertEquals(FixedPoint.fromDouble(1000.0), before[Asset.USD.id()]);
        r.execAll(List.of("CREATE u=1 market=1 side=0 type=0 px=600.0 qty=1.0 rid=1")); // the order's hold
        assertEquals("the hold applied", FixedPoint.fromDouble(600.0), r.engine().account(1).locked(Asset.USD.id()));
        assertArrayEquals("hold must move avail->locked, not change the total", before, perAssetTotal(r.engine()));
        assertStructural(r.engine(), "hold");
    }

    @Test
    public void settlementConservesEveryAsset() {
        CoreScenarioRunner r = CoreScenarioRunner.newRunner();
        r.execAll(orders(60000.0));
        long[] before = perAssetTotal(r.engine());
        r.execAll(List.of(
                "METRADE id=1 market=1 taker=2 maker=1 px=60000.0 qty=1.0 takerBuy=1 seq=4 jseq=4 epoch=24301"));
        assertEquals("the trade settled", 1L, r.engine().getLastAppliedTradeId());
        assertArrayEquals("settlement must conserve every asset", before, perAssetTotal(r.engine()));
        // And the money actually landed where it should:
        assertEquals(FixedPoint.fromDouble(1.0), r.engine().account(200).available(Asset.BTC.id()));
        assertEquals(FixedPoint.fromDouble(60000.0), r.engine().account(100).available(Asset.USD.id()));
        assertStructural(r.engine(), "settle");
    }

    @Test
    public void buyPriceImprovementResidualIsConservedAndReleased() {
        // Buyer holds 60000 USD for 1 BTC but fills at the maker's 59000; the 1000 residual is released when the order
        // ends FILLED (in that trade's apply under behaviour 4, no separate release command)
        CoreScenarioRunner r = CoreScenarioRunner.newRunner();
        r.execAll(orders(59000.0));
        long[] before = perAssetTotal(r.engine());
        r.execAll(List.of(
                "METRADE id=1 market=1 taker=2 maker=1 px=59000.0 qty=1.0 takerBuy=1 seq=4 jseq=4 epoch=24301"));
        assertEquals("both orders ended FILLED", 0, r.engine().orders().orders().size());
        assertArrayEquals("price-improvement settle+release must conserve every asset", before, perAssetTotal(r.engine()));
        // Buyer keeps the 1000 USD improvement as available; seller receives 59000 USD.
        assertEquals(FixedPoint.fromDouble(1000.0), r.engine().account(200).available(Asset.USD.id()));
        assertEquals(FixedPoint.fromDouble(59000.0), r.engine().account(100).available(Asset.USD.id()));
        assertEquals(0L, r.engine().account(200).locked(Asset.USD.id()));
        assertStructural(r.engine(), "price-improvement");
    }

    // ---- helpers ----

    /**
     * Past the genesis: seller 100 rests SELL 1 BTC at {@code sellPx} (order 1, leg 101), buyer 200 BUY 1 BTC at 60000
     * (order 2, leg 102, hold 60000 USD); both acked by the ME at journalSeq 2 and 3.
     */
    private static List<String> orders(final double sellPx) {
        return List.of(
                "V3GENESIS",
                "GATE market=0 open=1",
                "DEPOSIT u=100 asset=1 amt=1.0",          // seller: 1 BTC
                "DEPOSIT u=200 asset=0 amt=60000.0",      // buyer: 60000 USD
                "CREATE u=100 market=1 side=1 type=0 px=" + sellPx + " qty=1.0 rid=1",
                "CREATE u=200 market=1 side=0 type=0 px=60000.0 qty=1.0 rid=2",
                "MEOUTCOME order=1 kind=0 attempt=0 result=0 leg=101 seq=2 jseq=2 epoch=24301",
                "MEOUTCOME order=2 kind=0 attempt=0 result=0 leg=102 seq=3 jseq=3 epoch=24301");
    }

    /** Σ(available + locked) over all accounts, per asset. */
    private static long[] perAssetTotal(CoreEngine e) {
        long[] t = new long[N];
        e.forEachAccount(acc -> {
            for (int a = 0; a < N; a++) {
                t[a] += acc.available(a) + acc.locked(a);
            }
        });
        return t;
    }

    /** No negative balances, and for each (account, asset) locked == Σ remaining over that asset's holds. */
    static void assertStructural(CoreEngine e, String ctx) {
        e.forEachAccount(acc -> {
            long[] sumHold = new long[N];
            acc.forEachHold((orderId, assetId, remaining) -> sumHold[assetId] += remaining);
            for (int a = 0; a < N; a++) {
                assertTrue(ctx + ": available>=0 (user " + acc.userId() + " asset " + a + ")", acc.available(a) >= 0);
                assertTrue(ctx + ": locked>=0 (user " + acc.userId() + " asset " + a + ")", acc.locked(a) >= 0);
                assertEquals(ctx + ": locked==Σholds (user " + acc.userId() + " asset " + a + ")",
                        acc.locked(a), sumHold[a]);
            }
        });
    }
}
