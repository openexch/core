// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.junit.Test;

import static com.openexchange.core.application.engine.config.CoreConfigStateMachine.Decision.*;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.*;
import static org.junit.Assert.*;

/** Exercise each limit independently with complete rows, including the shared-quote case. */
public class CatalogBoundaryTest {
    private static CoreConfigCommand pairs(int assets, int markets) {
        final CoreConfigCommand c = V3Genesis.config(1, 5);
        c.assets = new AssetDef[assets];
        c.assets[0] = new AssetDef(0, "USD", 8);
        for (int i = 1; i < assets; i++) {
            c.assets[i] = new AssetDef(i, "X" + i, 8);
        }
        c.markets = new MarketDef[markets];
        for (int i = 0; i < markets; i++) {
            // Fill the USD pairs first, then cross the same assets against X1.
            final int base = i < assets - 1 ? i + 1 : i - assets + 3;
            final int quote = i < assets - 1 ? 0 : 1;
            final String symbol = c.assets[base].code() + "-" + c.assets[quote].code();
            c.markets[i] = new MarketDef(i + 1, symbol, base, quote, ONE / 2, ONE, 100 * ONE, ONE / 10);
        }
        return c;
    }

    @Test
    public void validRowsAtBothEdgesSurviveReportingAndRecovery() {
        for (int assets : new int[]{63, 64}) {
            for (int markets : new int[]{63, 64}) {
                final CoreConfigCommand c = pairs(assets, markets);
                assertEquals(ADOPT, new CoreConfigStateMachine().decide(c));
                final OrderRig r = OrderRig.open(c);
                final int[] size = {0};
                r.engine.setEventSink(new CoreEventPublisher((buffer, offset, bytes, channel, routing) -> {
                    assertEquals("only one report", 0, size[0]);
                    size[0] = bytes;
                }, () -> true));
                r.engine.requestCoreConfig(1);
                assertEquals(75 + 102 * markets + 13 * assets, size[0]);
                final byte[] snapshot = image(r.engine);
                assertArrayEquals(snapshot, image(restore(snapshot)));
            }
        }
    }

    @Test
    public void oneExtraPairOrAssetIsRefusedBeforeAdoption() {
        final CoreConfigStateMachine state = new CoreConfigStateMachine();
        final CoreConfigCommand tooManyPairs = pairs(64, 65);
        final CoreConfigCommand tooManyAssets = pairs(65, 64);
        assertTrue(CoreConfigStateMachine.invalidReason(tooManyPairs).contains("65 markets"));
        assertTrue(CoreConfigStateMachine.invalidReason(tooManyAssets).contains("65 assets"));
        assertEquals(INVALID, state.decide(tooManyPairs));
        assertEquals(INVALID, state.decide(tooManyAssets));
        assertFalse(state.configured());
    }

    @Test
    public void preflightChecksEachTailAgainstItsOwnCapacityWithoutMutation() {
        for (int count : new int[]{63, 64}) {
            var assets = OrderRig.open(pairs(count, 63));
            var markets = OrderRig.open(pairs(64, count));
            byte[] a = image(assets.engine);
            byte[] m = image(markets.engine);
            AssetDef extra = new AssetDef(count, "ADA", 8);
            MarketDef cross = pairs(64, count + 1).markets[count];
            var risk = markets.riskConfig(count + 1, 1);
            var example = new CatalogAddition.LimitExample(ONE, ONE);
            if (count == 63) {
                assertEquals(extra, CatalogAddition.prepare(assets.engine.coreConfig(), V3Genesis.GENESIS_ID,
                        1, extra, null, null, null).asset());
                assertEquals(cross, CatalogAddition.prepare(markets.engine.coreConfig(), V3Genesis.GENESIS_ID,
                        1, null, cross, risk, example).market());
            } else {
                assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(assets.engine.coreConfig(),
                        V3Genesis.GENESIS_ID, 1, extra, null, null, null));
                assertThrows(IllegalArgumentException.class, () -> CatalogAddition.prepare(markets.engine.coreConfig(),
                        V3Genesis.GENESIS_ID, 1, null, cross, risk, example));
            }
            assertArrayEquals(a, image(assets.engine));
            assertArrayEquals(m, image(markets.engine));
        }
    }

    @Test
    public void replacingAFullTableCannotRenumberLiveOrdersOrTheirHolds() {
        final OrderRig r = OrderRig.open(pairs(63, 62));
        r.deposit(11, 0, 40 * ONE);
        r.create(r.limit(11, 62, 0, 12 * ONE, 2 * ONE));
        assertEquals(24 * ONE, r.engine.account(11).locked(0));
        final byte[] before = image(r.engine);
        final CoreConfigCommand addition = pairs(64, 63);
        addition.configVersion++;
        assertEquals(ADOPT, new CoreConfigStateMachine().decide(addition));
        for (var engine : new com.openexchange.core.application.engine.CoreEngine[]{r.engine, restore(before)}) {
            assertEquals(INVALID, engine.coreConfig().decide(addition));
            assertFalse(engine.gate().admits(63));
            assertTrue(engine.gate().admits(62));
            assertEquals(0, engine.account(11).holdAssetId(1));
            assertArrayEquals(before, image(engine));
        }
    }
}
