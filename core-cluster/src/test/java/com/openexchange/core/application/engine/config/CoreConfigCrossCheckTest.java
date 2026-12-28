// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.CoreScenarioRunner;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef;
import com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The recorded CoreConfig against the build that reads it: the catalog of the genesis is the truth (nothing compiled is
 * compared with it), a restored behaviour this build does not run is refused, and the CORE_CONFIG section of the snapshot
 * keeps every field. Which build may take a switch is {@link TermRuleTest}.
 */
public class CoreConfigCrossCheckTest {

    private static final long TS = 1_700_000_000_000L;
    private static final long ONE = 100_000_000L;
    private static final long TICK = ONE / 100;
    private static final long MIN = TICK;
    private static final long MAX = 1_000_000 * ONE;
    private static final long LOT = ONE / 1_000;
    private static final int CORE_CONFIG_TEMPLATE = 70;
    private static final int CREATE_ORDER_TEMPLATE = 50;

    /** One node: engine, recording sink, recording failFast. */
    private static final class Node {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        int failFastCalls;
        int mark;

        Node() {
            engine.setEventSink(sink);
            engine.setConfigFailFast(() -> failFastCalls++);
            TestBuilds.standIn(engine, TestBuilds.NEXT); // a build that also runs 6, the test's behaviour 2 (see config)
        }

        CoreConfigStateMachine cfg() {
            return engine.coreConfig();
        }

        void apply(final CoreConfigCommand c) {
            engine.applyCoreConfig(c, TS);
        }

        void markNow() {
            mark = sink.events().size();
        }

        List<CoreEngineEvent> events() {
            return sink.events().subList(mark, sink.events().size());
        }

        CoreEngineEvent.AdminAck onlyAdminAck() {
            final List<CoreEngineEvent.AdminAck> acks = new ArrayList<>();
            for (final CoreEngineEvent e : events()) {
                if (e instanceof CoreEngineEvent.AdminAck a) {
                    acks.add(a);
                }
            }
            assertEquals("exactly one AdminAck in " + events(), 1, acks.size());
            assertEquals(CORE_CONFIG_TEMPLATE, acks.get(0).refTemplateId());
            return acks.get(0);
        }

        <T extends CoreEngineEvent> T first(final Class<T> type) {
            for (final CoreEngineEvent e : events()) {
                if (type.isInstance(e)) {
                    return type.cast(e);
                }
            }
            throw new AssertionError("no " + type.getSimpleName() + " in " + events());
        }

        void deposit(final long user, final int asset, final long amount) {
            final DepositCommand d = new DepositCommand();
            d.reset();
            d.setUserId(user);
            d.setAssetId(asset);
            d.setAmount(amount);
            engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, TS);
        }

        void openGate() {
            if (engine.limits().maxRememberedRequests() == 0) {
                com.openexchange.core.determinism.V3Genesis.boundRequests(engine, com.openexchange.core.determinism.V3Genesis.REMEMBERED);
            }
            engine.gate().clearAll(OrderEntryGate.GLOBAL);
            engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        }
    }

    /** The config at {@code version}, behaviour {@code behavior + 4}: the test's 1 is behaviour 5, its 2 is 6. */
    private static CoreConfigCommand config(final long version, final long behavior) {
        return CoreScenarioRunner.coreConfigFor(version, behavior + 4, TICK, MIN, MAX, LOT, 900 + version);
    }

    @Test
    public void aCatalogOfItsOwnIsAdoptedAndNothingCompiledIsComparedWithIt() {
        final Node n = new Node();
        final CoreConfigCommand c = config(1, 1);
        c.assets = new AssetDef[] {new AssetDef(0, "EUR", 8), new AssetDef(1, "XBT", 8)};
        c.markets = new MarketDef[] {new MarketDef(1, "XBT-EUR", 1, 0, TICK, MIN, MAX, LOT)};
        n.apply(c);
        assertEquals(AdminResult.ADOPTED, n.onlyAdminAck().result());
        assertEquals("XBT-EUR", n.cfg().recorded().markets[0].symbol());
        assertEquals(0, n.failFastCalls);
        assertNull(n.cfg().crossCheck());
    }

    @Test
    public void validAdoptCallsNothing() {
        final Node n = new Node();
        n.markNow();
        n.apply(config(1, 1));
        assertEquals(AdminResult.ADOPTED, n.onlyAdminAck().result());
        assertNotNull(n.cfg().recorded());
        final CoreEngineEvent.ConfigApplied applied = n.first(CoreEngineEvent.ConfigApplied.class);
        assertEquals(ConfigKind.CORE, applied.kind());
        assertEquals(0, applied.marketId());
        assertEquals(1, applied.configVersion());
        assertEquals("a matching node does not halt", 0, n.failFastCalls);
        assertNull(n.cfg().crossCheck());
    }

    @Test
    public void restoredImageWhoseBehaviorVersionIsUnsupportedIsRefusedAtRestore() {
        final Node a = new Node();
        a.apply(config(1, 1));
        a.apply(config(2, 2));
        assertEquals(6, a.cfg().behaviorVersion());
        final byte[] image = bytes(a.engine);

        // a jar that does not run the image's behaviour refuses the image while decoding it, before anything is installed
        final Node narrowed = new Node();
        TestBuilds.install(narrowed.engine, BehaviourTable.CURRENT);
        final IllegalStateException refused = org.junit.Assert.assertThrows(IllegalStateException.class,
                () -> restoreInto(narrowed, image));
        assertTrue(refused.getMessage(), refused.getMessage().contains("records behaviour 6"));
        assertNull("nothing installed", narrowed.cfg().recorded());

        final Node full = new Node();
        restoreInto(full, image);
        assertEquals("control: the build that runs it restores the same image without halting", 0, full.failFastCalls);
        assertEquals(6, full.cfg().behaviorVersion());
        assertNull(full.cfg().crossCheck());
    }

    // ---- section 2: snapshot section 0 CORE_CONFIG ----

    @Test
    public void noConfigRecordedWritesNoCatalogSectionAndRestoresToNoneRecorded() {
        final Node a = new Node();
        a.deposit(1, 0, 10 * ONE);
        final byte[] image = bytes(a.engine);
        assertFalse("the catalog section is written only when a config is recorded: " + sectionIds(image),
                sectionIds(image).contains((int) BalanceSnapshotCodec.SECTION_CATALOG));
        final Node b = new Node();
        restoreInto(b, image);
        assertNull(b.cfg().recorded());
        assertEquals("no behaviour runs before a CoreConfig", 0, b.cfg().behaviorVersion());
        assertEquals(0, b.failFastCalls);
        // "none recorded" is a real state: the first CoreConfig after this restore is an ADOPT
        b.markNow();
        b.apply(config(1, 1));
        assertEquals(AdminResult.ADOPTED, b.onlyAdminAck().result());
        assertNotNull(b.cfg().recorded());
    }

    @Test
    public void recordedV2ConfigRoundTripsEveryFieldAndReserializesByteIdentical() {
        final Node a = new Node();
        a.apply(config(1, 1));
        a.apply(config(2, 2));
        final CoreConfigCommand recorded = a.cfg().recorded();
        assertNotNull(recorded);
        final byte[] image = bytes(a.engine);
        assertEquals("catalog precedes accounts", (int) BalanceSnapshotCodec.SECTION_CATALOG,
                (int) sectionIds(image).get(0));

        final Node b = new Node();
        restoreInto(b, image);
        final CoreConfigCommand back = b.cfg().recorded();
        assertNotNull(back);
        assertEquals(2, back.configVersion);
        assertEquals(6, back.behaviorVersion);
        assertEquals(recorded.configVersion, back.configVersion);
        assertEquals(recorded.behaviorVersion, back.behaviorVersion);
        assertArrayEquals("markets, ascending marketId, every field", recorded.markets, back.markets);
        assertArrayEquals("assets, ascending assetId, every field", recorded.assets, back.assets);
        assertEquals(TICK, back.markets[0].tickSize());
        assertEquals(MIN, back.markets[0].minPrice());
        assertEquals(MAX, back.markets[0].maxPrice());
        assertEquals(LOT, back.markets[0].lotSize());
        assertEquals(6, b.cfg().behaviorVersion());
        assertEquals(0, b.failFastCalls);
        assertArrayEquals("bytes are a function of state", image, bytes(b.engine));
    }

    @Test
    public void restoredEngineEnforcesTickLotAndBandAtAdmission() {
        final Node a = new Node();
        a.apply(config(1, 1)); // the genesis: nothing is admitted before it
        assertTrue("the feed binds before the gate opens (an unbound image with GLOBAL OPEN is refused at restore)",
                com.openexchange.core.determinism.V3Genesis.bind(a.engine, 1L, TS));
        a.openGate();
        a.deposit(1, 0, 1_000_000 * ONE);
        a.apply(config(2, 1));
        final byte[] image = bytes(a.engine);

        final Node b = new Node();
        restoreInto(b, image);
        assertEquals(2L, b.cfg().recorded().configVersion);

        b.markNow();
        b.engine.orders().applyCreate(limit(1, 100 * ONE + 1, ONE, 1), TS);
        assertReject(b, CoreRejectReason.PRICE_OFF_TICK);
        b.markNow();
        b.engine.orders().applyCreate(limit(1, MAX + TICK, ONE, 2), TS);
        assertReject(b, CoreRejectReason.PRICE_OUT_OF_BAND);
        b.markNow();
        b.engine.orders().applyCreate(limit(1, 100 * ONE, ONE + 1, 3), TS);
        assertReject(b, CoreRejectReason.QTY_OFF_LOT);
        assertEquals("structural refusals store nothing", 0, b.engine.orders().orders().size());
        b.markNow();
        b.engine.orders().applyCreate(limit(1, 100 * ONE, ONE, 4), TS);
        assertNotNull("an on-tick, on-lot, in-band order passes", b.first(CoreEngineEvent.OrderAck.class));
        assertEquals(1, b.engine.orders().orders().size());
    }

    // ---- helpers ----

    private static void assertReject(final Node n, final CoreRejectReason expected) {
        final CoreEngineEvent.OrderReject rej = n.first(CoreEngineEvent.OrderReject.class);
        assertEquals(expected, rej.reason());
        assertEquals(CREATE_ORDER_TEMPLATE, rej.refTemplateId());
    }

    private static CreateOrderCommand limit(final int market, final long price, final long qty, final long request) {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.correlationId = 7_000 + request;
        c.userId = 1;
        c.marketId = market;
        c.side = 0; // BUY
        c.orderType = 0; // LIMIT
        c.timeInForce = 0; // GTC
        c.price = price;
        c.quantity = qty;
        c.requestIdHigh = 0xC0FEL;
        c.requestIdLow = request;
        return c;
    }

    /** Copied from OrderSnapshotSectionsTest. */
    private static byte[] bytes(final CoreEngine e) {
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int len = BalanceSnapshotCodec.serialize(e, buf);
        final byte[] out = new byte[len];
        buf.getBytes(0, out);
        return out;
    }

    /**
     * OrderSnapshotSectionsTest's restore(), into a node whose failFast (and supported set) is installed BEFORE
     * the image is read: the cross-check runs during deserialize or verifyRestoredInvariants.
     */
    private static void restoreInto(final Node n, final byte[] image) {
        final BalanceSnapshotCodec.Decoded d =
                BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, n.engine);
        assertEquals(image.length, d.bytesConsumed);
        n.engine.verifyRestoredInvariants();
    }

    /** Section ids in the image: 8 longs of scalars, the flags byte, the section count, then id/length/payload. */
    private static List<Integer> sectionIds(final byte[] image) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        int pos = 8 * 8 + 1 + 1; // tag, 7 scalars, flags, cluster time unit
        final int count = b.getInt(pos);
        pos += 4;
        final List<Integer> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ids.add((int) b.getShort(pos));
            pos += 2;
            final int len = b.getInt(pos);
            pos += 4 + len;
        }
        assertEquals("section walk ends at the image end", image.length, pos);
        return ids;
    }
}
