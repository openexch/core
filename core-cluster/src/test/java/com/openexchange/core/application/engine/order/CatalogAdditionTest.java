// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CatalogAddition.LimitExample;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.*;
import static org.junit.Assert.*;

public class CatalogAdditionTest {
    private static final AssetDef ADA = new AssetDef(3, "ADA", 8);
    private static final MarketDef PAIR = new MarketDef(4, "ADA-USD", 3, 0, ONE, ONE, 10 * ONE, ONE);
    private static final LimitExample EXAMPLE = new LimitExample(2 * ONE, ONE);
    private static final long GENESIS = V3Genesis.GENESIS_ID;

    private static OrderRig opened() {
        var config = catalog(3);
        config.assets = new AssetDef[]{new AssetDef(0, "USD", 8), new AssetDef(1, "BTC", 8),
                new AssetDef(2, "ETH", 8)};
        config.markets = new MarketDef[]{
                new MarketDef(1, "BTC-USD", 1, 0, ONE, ONE, 10 * ONE, ONE),
                new MarketDef(2, "ETH-USD", 2, 0, ONE, ONE, 10 * ONE, ONE),
                new MarketDef(3, "ETH-BTC", 2, 1, ONE, ONE, 10 * ONE, ONE)};
        return OrderRig.open(config);
    }

    @Test
    public void pendingPairStaysUntradeableWhileOldOrdersSettleAcrossRestore() {
        OrderRig r = opened();
        r.deposit(11, 0, 40 * ONE);
        r.deposit(12, 1, 4 * ONE);
        r.create(r.limit(11, 1, 0, 5 * ONE, 2 * ONE));
        r.create(r.limit(12, 1, 1, 5 * ONE, 2 * ONE));
        byte[] before = image(r.engine);
        CoreEngine control = restore(before);
        RiskConfigSetCommand risk = r.riskConfig(4, 1);
        var plan = CatalogAddition.prepare(r.engine.coreConfig(), GENESIS, 1, ADA, PAIR, risk, EXAMPLE);
        risk.reset();
        assertEquals(100, plan.risk().maxOrdersPerSec());
        assertEquals(ADA, plan.asset());
        assertEquals(PAIR, plan.market());
        assertArrayEquals(before, image(r.engine));
        var restored = restore(before);
        assertEquals(plan, CatalogAddition.prepare(restored.coreConfig(), GENESIS, 1, ADA, PAIR, r.riskConfig(4, 1), EXAMPLE));
        for (var engine : new CoreEngine[]{control, r.engine, restored}) {
            assertFalse(engine.coreConfig().validAsset(3));
            assertFalse(engine.gate().admits(4));
            assertTrue(engine.gate().admits(1));
            assertTrue(engine.onMeTrade(2, 2, 1, 1, 101, 11, 102, 12, 5 * ONE, ONE,
                    true, r.now, 1, 2, GENESIS, r.now));
            assertEquals(5 * ONE, engine.account(11).locked(0));
            assertEquals(ONE, engine.account(11).available(1));
            assertEquals(5 * ONE, engine.account(12).available(0));
            engine.verifyRestoredInvariants();
        }
        assertArrayEquals(image(r.engine), image(restored));
        assertArrayEquals(image(control), image(r.engine));
        r.markNow();
        r.create(r.limit(11, 4, 0, 5 * ONE, ONE));
        assertEquals(CoreRejectReason.UNKNOWN_MARKET, r.reject().reason());
        assertEquals(5 * ONE, r.engine.account(11).locked(0));
    }

    @Test
    public void assetAloneAndCrossBetweenExistingAssetsAreIndependent() {
        OrderRig r = opened();
        var state = r.engine.coreConfig();
        var cross = new MarketDef(4, "BTC-ETH", 1, 2, ONE, ONE, 10 * ONE, ONE);
        assertEquals(ADA, CatalogAddition.prepare(state, GENESIS, 1, ADA, null, null, null).asset());
        assertEquals(cross, CatalogAddition.prepare(state, GENESIS, 1, null, cross, r.riskConfig(4, 1), EXAMPLE).market());
        assertEquals(3, state.assetCount());
        assertNull(state.market(4));
    }

    @Test
    public void exampleMustRespectBothGridsAndAllBounds() {
        var r = opened();
        var state = r.engine.coreConfig();
        var risk = r.riskConfig(4, 1);
        risk.minQuantity = ONE;
        risk.maxQuantity = ONE;
        risk.minNotional = risk.maxNotional = ONE + ONE / 2;
        for (var example : new LimitExample[]{null, new LimitExample(ONE, ONE),
                new LimitExample(ONE + ONE / 2, ONE), EXAMPLE}) {
            assertThrows(IllegalArgumentException.class, () ->
                    CatalogAddition.prepare(state, GENESIS, 1, ADA, PAIR, risk, example));
        }
        risk.minNotional = risk.maxNotional = 2 * ONE;
        assertEquals(PAIR, CatalogAddition.prepare(state, GENESIS, 1, ADA, PAIR, risk, EXAMPLE).market());
        risk.minQuantity = 1;
        risk.maxQuantity = Long.MAX_VALUE;
        for (var example : new LimitExample[]{new LimitExample(4 * ONE, ONE / 2),
                new LimitExample(10 * ONE, Long.MAX_VALUE / ONE * ONE)}) {
            assertThrows(IllegalArgumentException.class, () ->
                    CatalogAddition.prepare(state, GENESIS, 1, ADA, PAIR, risk, example));
        }
        risk.maxPositionPerMarket = ONE - 1;
        assertThrows(IllegalArgumentException.class, () ->
                CatalogAddition.prepare(state, GENESIS, 1, ADA, PAIR, risk, EXAMPLE));
    }

    @Test
    public void rejectsStaleOrConflictingRowsAndIncompleteRiskWithoutChangingState() {
        OrderRig r = opened();
        byte[] before = image(r.engine);
        var state = r.engine.coreConfig();
        var risk = r.riskConfig(4, 1);
        assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(state, GENESIS + 1, 1, ADA, PAIR, risk, EXAMPLE));
        assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(state, GENESIS, 2, ADA, PAIR, risk, EXAMPLE));
        for (AssetDef bad : new AssetDef[]{new AssetDef(1, "ADA", 8), new AssetDef(3, "USD", 8),
                new AssetDef(3, "ADA", 2), new AssetDef(4, "ADA", 8)}) {
            assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(state, GENESIS, 1, bad, null, null, null));
        }
        for (var bad : new MarketDef[]{
                new MarketDef(4, "BTC-ETH", 1, 2, ONE, ONE, 10 * ONE, ONE),
                new MarketDef(3, "ADA-USD", 3, 0, ONE, ONE, 10 * ONE, ONE),
                new MarketDef(4, "ADA-BTC", 3, 0, ONE, ONE, 10 * ONE, ONE),
                new MarketDef(4, "ADA-USD", 3, 0, 1, 1, ONE, 1)}) {
            assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(state, GENESIS, 1, ADA, bad, risk, EXAMPLE));
        }
        risk.maxOpenOrders = 0;
        for (var bad : new RiskConfigSetCommand[]{null, risk, r.riskConfig(3, 1), r.riskConfig(4, 2)}) {
            assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(state, GENESIS, 1, ADA, PAIR, bad, EXAMPLE));
        }
        assertArrayEquals(before, image(r.engine));
    }
}
