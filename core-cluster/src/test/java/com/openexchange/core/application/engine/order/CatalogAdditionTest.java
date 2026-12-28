// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.commands.AddMarketCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import org.junit.Test;

import java.util.Arrays;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.catalog;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

/** The preflight of one added market: what it lets through and that it only reads. */
public class CatalogAdditionTest {
    private static final AssetDef A3 = new AssetDef(3, "A3", 8);
    private static final MarketDef ROW = new MarketDef(4, "A3-A0", 3, 0, ONE, ONE, 10 * ONE, ONE);

    private final CoreConfigCommand recorded = catalog(3);

    private static RiskConfigSetCommand risk(final Consumer<RiskConfigSetCommand> change) {
        final RiskConfigSetCommand r = new OrderRig().riskConfig(4, 1);
        change.accept(r);
        return r;
    }

    private CatalogAddition judge(final Consumer<RiskConfigSetCommand> change, final long price, final long quantity) {
        return CatalogAddition.judge(recorded, new AddMarketCommand(1, V3Genesis.GENESIS_ID, 1, ROW, new AssetDef[] {A3},
                risk(change), price, quantity));
    }

    private void refused(final String part, final CatalogAddition a) {
        assertNotNull("expected a refusal with: " + part, a.refusal());
        assertEquals(a.refusal(), true, a.refusal().contains(part));
        assertNull(a.catalog());
    }

    @Test
    public void theCandidateIsTheRecordedConfigWithTheRowsAtItsEnd() {
        final CatalogAddition a = judge(r -> { }, 2 * ONE, ONE);
        assertNull(a.refusal());
        assertEquals(2, a.catalog().configVersion);
        assertEquals(recorded.genesisId, a.catalog().genesisId);
        assertEquals(recorded.behaviorVersion, a.catalog().behaviorVersion);
        assertEquals(recorded.maxWireVersion, a.catalog().maxWireVersion);
        assertArrayEquals(recorded.markets, Arrays.copyOf(a.catalog().markets, 3));
        assertArrayEquals(recorded.assets, Arrays.copyOf(a.catalog().assets, 3));
        assertEquals(ROW, a.catalog().markets[3]);
        assertEquals(A3, a.catalog().assets[3]);
        assertEquals("only read", catalog(3).toString(), recorded.toString());
    }

    @Test
    public void theExampleMustRespectBothGridsAndAllBounds() {
        final Consumer<RiskConfigSetCommand> one = r -> {
            r.minQuantity = ONE;
            r.maxQuantity = ONE;
            r.minNotional = r.maxNotional = ONE + ONE / 2;
        };
        refused("example", judge(one, 0, 0));
        refused("notional", judge(one, ONE, ONE));
        refused("example", judge(one, ONE + ONE / 2, ONE)); // off the tick, and the only price in the limits
        refused("notional", judge(one, 2 * ONE, ONE));
        assertNull(judge(r -> {
            r.minQuantity = r.maxQuantity = ONE;
            r.minNotional = r.maxNotional = 2 * ONE;
        }, 2 * ONE, ONE).refusal());
        refused("example", judge(r -> { }, 4 * ONE, ONE / 2)); // off the lot
        refused("example", judge(r -> { }, 11 * ONE, ONE));
        refused("example", judge(r -> { }, 10 * ONE, Long.MAX_VALUE / ONE * ONE)); // the product does not fit
        refused("example", judge(r -> r.maxPositionPerMarket = ONE - 1, 2 * ONE, ONE));
        refused("example", judge(r -> r.minQuantity = 2 * ONE, 2 * ONE, ONE));
        refused("example", judge(r -> r.maxQuantity = ONE, 2 * ONE, 2 * ONE));
        refused("example", judge(r -> { }, 2 * ONE, -ONE));
    }

    @Test
    public void theRiskRecordIsVersionOneAndValid() {
        refused("risk", judge(r -> r.maxOpenOrders = 0, 2 * ONE, ONE));
        refused("risk", judge(r -> r.priceCollarBps = -1, 2 * ONE, ONE));
        refused("risk", judge(r -> r.configVersion = 2, 2 * ONE, ONE));
        refused("risk", judge(r -> r.marketId = 3, 2 * ONE, ONE));
        final MarketDef dust = new MarketDef(4, "A3-A0", 3, 0, 1, 1, ONE, 1);
        refused("one lot", CatalogAddition.judge(recorded, new AddMarketCommand(1, V3Genesis.GENESIS_ID, 1, dust,
                new AssetDef[] {A3}, risk(r -> { }), ONE, ONE)));
    }

    @Test
    public void theLastConfigVersionTakesNoMarket() {
        recorded.configVersion = CatalogAddition.MAX_CONFIG_VERSION - 1;
        assertEquals(CatalogAddition.MAX_CONFIG_VERSION, judge(r -> { }, 2 * ONE, ONE).catalog().configVersion);
        recorded.configVersion++;
        refused("the last one", judge(r -> { }, 2 * ONE, ONE));
    }
}
