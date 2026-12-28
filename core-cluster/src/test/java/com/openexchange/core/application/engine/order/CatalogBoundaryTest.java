// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.commands.AddMarketCommand;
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

    private static int reportBytes(final OrderRig r) {
        final int[] size = {0};
        r.engine.setEventSink(new CoreEventPublisher((buffer, offset, bytes, channel, routing) -> {
            assertEquals("only one report", 0, size[0]);
            size[0] = bytes;
        }));
        r.engine.requestCoreConfig(1);
        r.engine.setEventSink(r.sink);
        return size[0];
    }

    @Test
    public void validRowsAtBothEdgesSurviveReportingAndRecovery() {
        for (int assets : new int[]{63, 64}) {
            for (int markets : new int[]{63, 64}) {
                final CoreConfigCommand c = pairs(assets, markets);
                assertEquals(ADOPT, new CoreConfigStateMachine().decide(c));
                final OrderRig r = OrderRig.open(c);
                assertEquals(91 + 103 * markets + 13 * assets, reportBytes(r));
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

    private static AddMarketCommand addition(final OrderRig r, final MarketDef market, final AssetDef... assets) {
        return new AddMarketCommand(1, V3Genesis.GENESIS_ID, 1, market, assets, r.riskConfig(market.marketId(), 1), ONE, ONE);
    }

    @Test
    public void aMarketIsAddedUpToEachLimitAndNotPastIt() {
        // the last pair of 64 assets and 64 markets, and one that brings the last two assets
        final OrderRig last = OrderRig.open(pairs(64, 63));
        add(last, addition(last, pairs(64, 64).markets[63]));
        final OrderRig assets = OrderRig.open(pairs(62, 63));
        add(assets, addition(assets, new MarketDef(64, "X63-X62", 63, 62, ONE / 2, ONE, 100 * ONE, ONE / 10),
                new AssetDef(62, "X62", 8), new AssetDef(63, "X63", 8)));
        for (final OrderRig r : new OrderRig[] {last, assets}) {
            assertEquals(91 + 103 * 64 + 13 * 64, reportBytes(r));
            r.deposit(11, 63, ONE);
            assertArrayEquals(image(r.engine), image(restore(image(r.engine))));
            final byte[] full = image(r.engine);
            final MarketDef past = new MarketDef(65, "X5-X4", 5, 4, ONE / 2, ONE, 100 * ONE, ONE / 10);
            assertTrue(CatalogAddition.judge(r.engine.coreConfig().recorded(), addition(r, past)).refusal().contains("65 markets"));
            assertArrayEquals(full, image(r.engine));
        }
        final OrderRig full = OrderRig.open(pairs(64, 60));
        final MarketDef past = new MarketDef(61, "ADA-USD", 64, 0, ONE / 2, ONE, 100 * ONE, ONE / 10);
        assertTrue(CatalogAddition.judge(full.engine.coreConfig().recorded(), addition(full, past, new AssetDef(64, "ADA", 8)))
                .refusal().contains("65 assets"));
    }

    private static void add(final OrderRig r, final AddMarketCommand c) {
        r.engine.setMoneyJournalEnabled(true);
        r.markNow();
        r.engine.applyAddMarket(c, r.now);
        assertEquals(com.openexchange.core.domain.AdminResult.ACCEPTED,
                r.first(com.openexchange.core.determinism.CoreEngineEvent.AdminAck.class).result());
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
