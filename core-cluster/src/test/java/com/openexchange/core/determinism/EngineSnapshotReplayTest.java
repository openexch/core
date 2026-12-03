// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Determinism ∩ durability centerpiece: a snapshot/restore woven into a money-command stream must be
 * invisible to the output. For each case we run {@code A + B} and {@code A + SNAPSHOT + B} (where
 * {@code SNAPSHOT} serializes the engine and restores into a brand-new engine — an in-process
 * "restart") and assert the captured event streams are byte-identical. Balances, holds, and the
 * settlement high-water must flow continuously across the restart.
 *
 * <p>Behaviour 4: every case runs past the genesis; a hold is a core order's own (taken at the create); a settlement is a
 * trade between two core orders journalled by the ME (bound epoch, exactly-next journalSeq) and a residual is released
 * when the order ends. Each case also names the lines its run must produce, so a refused stream cannot pass as two
 * identical empty outputs.</p>
 */
public class EngineSnapshotReplayTest {

    @Test
    public void holdSurvivesRestartThenReleases() {
        List<String> a = List.of(
                "CLOCK 1000",
                "V3GENESIS",
                "GATE market=0 open=1",
                "DEPOSIT u=100 asset=0 amt=1000.0",
                "CREATE u=100 market=1 side=0 type=0 px=600.0 qty=1.0 rid=1",
                "MEOUTCOME order=1 kind=0 attempt=0 result=0 leg=101 seq=2 jseq=2 epoch=24301");
        List<String> b = List.of(
                "CANCEL u=100 order=1 rid=2",
                "METERMINAL order=1 leg=101 status=3 seq=3 jseq=3 epoch=24301");
        assertSnapshotTransparent(a, b, "BALANCE u=100 asset=0 avail=40000000000 locked=60000000000",
                "BALANCE u=100 asset=0 avail=100000000000 locked=0");
    }

    @Test
    public void partialSettleAcrossRestart() {
        // Seller holds 1.0 BTC, buyer holds quote for 1.0 BTC; restart, a 0.5 fill settles, then the residual is
        // released on each order's terminal.
        List<String> a = twoOrders();
        List<String> b = List.of(
                "METRADE id=1 market=1 taker=2 maker=1 px=60000.0 qty=0.5 takerBuy=1 seq=4 jseq=4 epoch=24301",
                "CANCEL u=100 order=1 rid=3",
                "METERMINAL order=1 leg=101 status=3 seq=5 jseq=5 epoch=24301",
                "CANCEL u=200 order=2 rid=4",
                "METERMINAL order=2 leg=102 status=3 seq=6 jseq=6 epoch=24301");
        assertSnapshotTransparent(a, b, "SETTLED tradeId=1 buyer=200 seller=100",
                "BALANCE u=100 asset=1 avail=150000000 locked=0", "BALANCE u=200 asset=0 avail=17000000000000 locked=0");
    }

    @Test
    public void settleIdempotencyHighWaterSurvivesRestart() {
        // tradeId 1 delivered again AFTER a restart settles nothing: the same journal entry is a DUPLICATE at the
        // belt (the applied digests ride the snapshot) and the same tradeId in a later entry is refused (the
        // high-water rides it: lastTradeId stays 1)
        final String trade = "METRADE id=1 market=1 taker=2 maker=1 px=60000.0 qty=0.5 takerBuy=1 takerLeg=102 makerLeg=101"
                + " takerUser=200 makerUser=100";
        List<String> a = new ArrayList<>(twoOrders());
        a.add(trade + " seq=4 jseq=4 epoch=24301");
        List<String> b = List.of(
                trade + " seq=4 jseq=4 epoch=24301",                // the same entry again: DUPLICATE
                "QUERY_FEED 1",
                trade + " seq=5 jseq=5 epoch=24301",                // a later entry naming tradeId 1: refused
                "QUERY_FEED 2");
        final String out = assertSnapshotTransparent(a, b, "SETTLED tradeId=1 buyer=200 seller=100",
                "FEEDPOS corr=1 consumePos=4 lastTradeId=1 journal=off epoch=24301 jseq=4 halted=FALSE haltReason=NONE",
                "SETTLEREJECTED trade=1 market=1 pos=5 reason=TRADE_GAP detail=2", "FEEDLATCH reason=SETTLE_REFUSED");
        assertEquals("tradeId 1 settles once", 1, out.split("SETTLED tradeId=1 ", -1).length - 1);
        assertTrue("the high-water stays 1: " + out, out.contains("FEEDPOS corr=2 consumePos=4 lastTradeId=1 "));
    }

    @Test
    public void doubleSnapshotIsAlsoTransparent() {
        List<String> a = List.of(
                "CLOCK 1000",
                "V3GENESIS",
                "GATE market=0 open=1",
                "DEPOSIT u=100 asset=0 amt=1000.0",
                "CREATE u=100 market=1 side=0 type=0 px=400.0 qty=1.0 rid=1");
        List<String> b = List.of(
                "CREATE u=100 market=1 side=0 type=0 px=200.0 qty=1.0 rid=2");

        String noSnap = CoreScenarioRunner.runLines(concat(a, b));
        String withSnaps = CoreScenarioRunner.runLines(concat(a, Arrays.asList("SNAPSHOT", "SNAPSHOT"), b));
        assertEquals(noSnap, withSnaps);
        assertTrue(noSnap, noSnap.contains("BALANCE u=100 asset=0 avail=40000000000 locked=60000000000"));
    }

    @Test
    public void snapshotOnEmptyStateThenActivityIsTransparent() {
        // the image of a virgin node (before the genesis), then the genesis and activity
        List<String> a = List.of("CLOCK 1000");
        List<String> b = List.of(
                "V3GENESIS",
                "GATE market=0 open=1",
                "DEPOSIT u=100 asset=0 amt=1000.0",
                "CREATE u=100 market=1 side=0 type=0 px=600.0 qty=1.0 rid=1");
        assertSnapshotTransparent(a, b, "BALANCE u=100 asset=0 avail=40000000000 locked=60000000000");
    }

    private static String assertSnapshotTransparent(List<String> a, List<String> b, String... mustContain) {
        String noSnap = CoreScenarioRunner.runLines(concat(a, b));
        String withSnap = CoreScenarioRunner.runLines(concat(a, List.of("SNAPSHOT"), b));
        assertEquals("snapshot/restore must be invisible to subsequent output", noSnap, withSnap);
        for (final String must : mustContain) {
            assertTrue("the run must produce '" + must + "'; it was:\n" + noSnap, noSnap.contains(must));
        }
        return noSnap;
    }

    /**
     * Past the genesis: seller 100 SELL 1 BTC at 60000 (order 1, leg 101), buyer 200 BUY 1 BTC at 60000 (order 2, leg
     * 102, hold 60000 USD), both acked by the ME at journalSeq 2 and 3.
     */
    private static List<String> twoOrders() {
        return List.of(
                "CLOCK 1000",
                "V3GENESIS",
                "GATE market=0 open=1",
                "DEPOSIT u=100 asset=1 amt=2.0",              // seller BTC
                "DEPOSIT u=200 asset=0 amt=200000.0",         // buyer USD
                "CREATE u=100 market=1 side=1 type=0 px=60000.0 qty=1.0 rid=1",
                "CREATE u=200 market=1 side=0 type=0 px=60000.0 qty=1.0 rid=2",
                "MEOUTCOME order=1 kind=0 attempt=0 result=0 leg=101 seq=2 jseq=2 epoch=24301",
                "MEOUTCOME order=2 kind=0 attempt=0 result=0 leg=102 seq=3 jseq=3 epoch=24301");
    }

    @SafeVarargs
    private static List<String> concat(List<String>... parts) {
        List<String> out = new ArrayList<>();
        for (List<String> p : parts) {
            out.addAll(p);
        }
        return out;
    }
}
