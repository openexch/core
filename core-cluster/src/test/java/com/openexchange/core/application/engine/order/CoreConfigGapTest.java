// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static com.openexchange.core.application.engine.order.TickLotBandSupport.LOT;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.PX_OFF_TICK;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Gap tests for the coverage critic's list (contract sections 2, 4 and 5): the recorded catalog at restore,
 * an asset the code does not name, precedence of the tick/lot/band shape against the gate and between band and tick, the
 * trailing-stop lot rule, and "only when a config is recorded".
 */
public class CoreConfigGapTest {

    private static byte[] bytes(final CoreEngine e) {
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int len = BalanceSnapshotCodec.serialize(e, buf);
        final byte[] out = new byte[len];
        buf.getBytes(0, out);
        return out;
    }

    /** The genesis catalog with asset 1 named {@code code}: a catalog this build has nowhere in its code. */
    private static CoreConfigCommand withAsset1Named(final String code) {
        final CoreConfigCommand c = TickLotBandSupport.genesis(LOT);
        c.assets[1] = new CoreConfigCommand.AssetDef(1, code, 8);
        for (int i = 0; i < c.markets.length; i++) {
            final CoreConfigCommand.MarketDef m = c.markets[i];
            c.markets[i] = new CoreConfigCommand.MarketDef(m.marketId(),
                    c.assets[m.baseAssetId()].code() + "-" + c.assets[m.quoteAssetId()].code(), m.baseAssetId(), m.quoteAssetId(),
                    m.tickSize(), m.minPrice(), m.maxPrice(), m.lotSize());
        }
        return c;
    }

    private static CoreEngine engine(final RecordingCoreSink sink, final AtomicInteger halts) {
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        e.setEventSink(sink);
        e.setConfigFailFast(halts::incrementAndGet);
        return e;
    }

    private static AdminResult adopt(final CoreEngine e, final RecordingCoreSink sink, final CoreConfigCommand c) {
        final int from = sink.events().size();
        e.applyCoreConfig(c, 1L);
        return ((CoreEngineEvent.AdminAck) sink.events().get(from)).result();
    }

    @Test
    public void s4a_aRestoredImageBringsItsOwnCatalogAndATornOneIsRefused() {
        // the recorded catalog is the only one: a node restores the image's names, whatever its code calls the markets
        final RecordingCoreSink sink = new RecordingCoreSink();
        final AtomicInteger halts = new AtomicInteger();
        final CoreEngine source = engine(sink, halts);
        assertEquals(AdminResult.ADOPTED, adopt(source, sink, withAsset1Named("XBT")));
        final byte[] image = bytes(source);

        final CoreEngine target = engine(new RecordingCoreSink(), halts);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, target);
        assertEquals("XBT-USD", target.coreConfig().recorded().markets[0].symbol());
        assertNull(target.coreConfig().crossCheck());
        assertEquals("nothing to halt for", 0, halts.get());
        assertArrayEquals("the restored node writes the same image", image, bytes(target));

        // an image whose market is named after an asset the catalog does not have is refused, never half installed
        final byte[] torn = image.clone();
        final int at = new String(torn, java.nio.charset.StandardCharsets.ISO_8859_1).indexOf("XBT-USD");
        assertTrue("fixture: the symbol is in the image", at > 0);
        torn[at] = 'Y';
        final CoreEngine refused = engine(new RecordingCoreSink(), halts);
        final IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(new UnsafeBuffer(torn), 0, torn.length, refused));
        assertTrue(e.getMessage(), e.getMessage().contains("CORE_CONFIG") && e.getMessage().contains("YBT-USD"));
        assertNull("nothing is recorded", refused.coreConfig().recorded());
    }

    @Test
    public void s4b_anExtraAssetIsAdoptedAndUsableAndAGapInTheIdsIsRefused() {
        final RecordingCoreSink sink = new RecordingCoreSink();
        final AtomicInteger halts = new AtomicInteger();
        final CoreEngine e = engine(sink, halts);
        final CoreConfigCommand c = TickLotBandSupport.genesis(LOT);
        final CoreConfigCommand.AssetDef[] assets = java.util.Arrays.copyOf(c.assets, c.assets.length + 1);
        c.assets = assets;
        assets[assets.length - 1] = new CoreConfigCommand.AssetDef(7, "ADA", 8);
        assertEquals("asset ids are dense: 7 after 5 is refused", AdminResult.REJECTED, adopt(e, sink, c));
        assertNull(e.coreConfig().recorded());
        assets[assets.length - 1] = new CoreConfigCommand.AssetDef(6, "ADA", 8);
        assertEquals(AdminResult.ADOPTED, adopt(e, sink, c));
        assertEquals("an asset the code does not name is no reason to halt", 0, halts.get());
        assertNull(e.coreConfig().crossCheck());
        final com.openexchange.core.domain.commands.DepositCommand d = new com.openexchange.core.domain.commands.DepositCommand();
        com.openexchange.core.determinism.V3Genesis.boundRequests(e, com.openexchange.core.determinism.V3Genesis.REMEMBERED);
        d.reset();
        d.setUserId(1);
        d.setAssetId(6);
        d.setAmount(5 * ONE);
        e.applyCommand(CoreEngine.CMD_DEPOSIT, d, 2L);
        assertEquals("the asset holds money", 5 * ONE, e.account(1).available(6));
    }

    @Test
    public void s5_aClosedGateWinsOverTheShapeRules() {
        final OrderRig r = TickLotBandSupport.funded();
        r.engine.applyOrderEntryGate(0L, 1, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        r.markNow();
        r.create(r.limit(1, 1, 0, PX_OFF_TICK, ONE));
        assertEquals("the gate is checked first (contract 5: right after the gate)", CoreRejectReason.GATE_CLOSED, r.reject().reason());
    }

    @Test
    public void s5_outOfBandIsReportedBeforeOffTick() {
        final OrderRig r = TickLotBandSupport.funded();
        r.markNow();
        r.create(r.limit(1, 1, 0, 5 * ONE + 30_000_000L, ONE)); // 5.3: below min AND off the 0.5 tick
        assertEquals(CoreRejectReason.PRICE_OUT_OF_BAND, r.reject().reason());
    }

    @Test
    public void s5_aTrailingStopFollowsTheLotRule() {
        final OrderRig r = TickLotBandSupport.funded();
        r.tick(1, 99 * ONE, 101 * ONE, 1);
        final CreateOrderCommand c = r.limit(2, 1, 1, 0L, 15_000_000L); // 0.15 off the 0.1 lot
        c.orderType = OrderEngine.TYPE_TRAILING_STOP;
        c.trailingDelta = 2 * ONE;
        r.markNow();
        r.create(c);
        assertEquals(CoreRejectReason.QTY_OFF_LOT, r.reject().reason());
        final CreateOrderCommand ok = r.limit(2, 1, 1, 0L, 30_000_000L);
        ok.orderType = OrderEngine.TYPE_TRAILING_STOP;
        ok.trailingDelta = 2 * ONE;
        r.markNow();
        r.create(ok);
        assertEquals("on the lot: armed", 1, r.count(CoreEngineEvent.OrderAck.class));
    }

    @Test
    public void s5_withNothingRecordedNothingIsAdmitted() {
        // no silent default: before the genesis CoreConfig there are no rules to admit under, so the create is refused
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        e.setEventSink(sink);
        final CreateOrderCommand c = new OrderRig().limit(1, 1, 0, PX_OFF_TICK, 15_000_000L);
        e.orders().applyCreate(c, 1L);
        assertEquals("no CoreConfig recorded: nothing is admitted, got " + sink.events(), 0, sink.events().size());
        assertEquals("no record", 0, e.orders().orders().size());
        assertEquals("the refusal is counted", 1L, e.unconfiguredRefusedCount());
    }
}
