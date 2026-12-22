// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.OrderEventRing;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Snapshot layout v9: the tag is -9, section 1 carries 20-byte hold records (orderId, assetId, remaining), section 2
 * carries 328-byte order records (the pending clientOrderId of a replace window after
 * {@code pendingExpectedOldRemaining}, then the worst price of a MARKET create), section 8 carries the recorded wire ceiling after the genesis id, the limits
 * record is section 13 and the order-event ring is section 14 with 192-byte money-schema v11 OrderEvent records, both
 * mandatory on every behaviour. v8 and v7 images are refused (the cut is a clean genesis). A ceiling outside
 * [12, 65534] is refused by the same rule as a config command. A ring section that disagrees with the limits
 * record, with the image's eventSeq or with its own records is refused, never half restored.
 */
public class SnapshotLayoutV9Test {

    private static final List<String> STORY = List.of(
            "CLOCK 1700000000000",
            "V3GENESIS behavior=4",
            "GATE market=0 open=1",
            "LIMITS ver=1 ttlMs=600000 cap=40 ring=5",
            "DEPOSIT u=1 asset=0 amt=100000.0",
            "CREATE u=1 market=1 side=0 type=0 px=100.0 qty=1.0 rid=1",
            "CREATE u=1 market=1 side=0 type=0 px=101.0 qty=1.0 rid=2",
            "CREATE u=1 market=1 side=0 type=0 px=102.0 qty=1.0 rid=3",
            "CREATE u=1 market=1 side=0 type=0 px=103.0 qty=1.0 rid=4",
            "CREATE u=1 market=1 side=0 type=0 px=104.0 qty=1.0 rid=5",
            "CREATE u=1 market=1 side=0 type=0 px=105.0 qty=1.0 rid=6",
            "CREATE u=1 market=1 side=0 type=0 px=106.0 qty=1.0 rid=7");

    private static byte[] image(final CoreEngine engine) {
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(engine, buf, 0); // first: the buffer grows while it is written
        return Arrays.copyOf(buf.byteArray(), length);
    }

    private static CoreEngine restore(final byte[] image) {
        final CoreEngine fresh = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, fresh);
        fresh.verifyRestoredInvariants();
        return fresh;
    }

    private static CoreEngine story() {
        final CoreScenarioRunner runner = CoreScenarioRunner.newRunner();
        runner.execAll(STORY);
        return runner.engine();
    }

    /** {offset of the section body, body length} for section {@code id}; fails when absent. */
    private static int[] section(final byte[] image, final int id) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        int p = 8 + 7 * 8 + 1 + 1;
        final int count = b.getInt(p);
        p += 4;
        for (int i = 0; i < count; i++) {
            final int sectionId = b.getShort(p);
            final int length = b.getInt(p + 2);
            if (sectionId == id) {
                return new int[] {p + 6, length};
            }
            p += 6 + length;
        }
        throw new AssertionError("no section " + id + " in the image");
    }

    private static void assertRefused(final byte[] image, final String text) {
        try {
            restore(image);
        } catch (final IllegalStateException expected) {
            assertTrue("refusal names '" + text + "', got: " + expected.getMessage(), expected.getMessage().contains(text));
            return;
        }
        fail("the image was restored; expected a refusal naming '" + text + "'");
    }

    @Test
    public void theImageCarriesTheTagTheLimitsAndTheWrappedRing() {
        final CoreEngine engine = story();
        final byte[] image = image(engine);
        final UnsafeBuffer b = new UnsafeBuffer(image);
        assertEquals(-9L, BalanceSnapshotCodec.LAYOUT_V9_TAG);
        assertEquals("the v9 tag leads the payload", BalanceSnapshotCodec.LAYOUT_V9_TAG, b.getLong(0));
        final int[] limits = section(image, BalanceSnapshotCodec.SECTION_LIMITS);
        assertEquals(BalanceSnapshotCodec.LIMITS_BYTES, limits[1]);
        assertEquals(1L, b.getLong(limits[0]));
        assertEquals(600_000L, b.getLong(limits[0] + 8));
        assertEquals(40, b.getInt(limits[0] + 16));
        assertEquals(5, b.getInt(limits[0] + 20));
        final int[] ring = section(image, BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING);
        assertEquals("seven events through a ring of five", 7L, engine.getEventSeq());
        assertEquals(BalanceSnapshotCodec.ORDER_EVENT_RING_HEAD_BYTES + 5 * OrderEventRing.RECORD_BYTES, ring[1]);
        assertEquals("capacity", 5, b.getInt(ring[0]));
        assertEquals("firstSeq", 3L, b.getLong(ring[0] + 4));
        assertEquals("count", 5, b.getInt(ring[0] + 12));
        assertEquals(192, OrderEventRing.RECORD_BYTES);
        for (int i = 0; i < 5; i++) {
            assertEquals("records in ascending eventSeq", 3L + i, b.getLong(ring[0] + 16 + i * OrderEventRing.RECORD_BYTES,
                    java.nio.ByteOrder.LITTLE_ENDIAN));
        }
    }

    @Test
    public void restoreThenSerializeIsTheSameImageAndTheSameReplay() {
        final CoreEngine engine = story();
        final byte[] image = image(engine);
        final CoreEngine restored = restore(image);
        assertArrayEquals("the image is a function of state", image, image(restored));
        final RecordingCoreSink a = new RecordingCoreSink();
        final RecordingCoreSink b = new RecordingCoreSink();
        engine.setEventSink(a);
        restored.setEventSink(b);
        for (final CoreEngine e : new CoreEngine[] {engine, restored}) {
            e.orders().applyRequestOrderEvents(1L, 2, 1_024);
            e.orders().applyRequestOrderEvents(2L, 0, 1_024);
            e.requestCoreConfig(3L);
        }
        assertEquals("the replies are equal, record bytes included", a.events(), b.events());
        assertEquals("five replayed, two terminators, one report", 8, a.events().size());
    }

    /** Section 2: seven live orders of 328 bytes, the pending clientOrderId 0/0 outside a window, then the worst price. */
    @Test
    public void theOrderRecordIs328BytesWithThePendingClientOrderIdAfterTheAmendReference() {
        final CoreEngine engine = story();
        final byte[] image = image(engine);
        final UnsafeBuffer b = new UnsafeBuffer(image);
        assertEquals(328, com.openexchange.core.application.engine.order.CoreOrder.SNAPSHOT_BYTES);
        final int[] orders = section(image, BalanceSnapshotCodec.SECTION_ORDERS);
        final int count = b.getInt(orders[0]);
        assertEquals("seven live orders", 7, count);
        assertEquals(4 + count * 328, orders[1]);
        for (int i = 0; i < count; i++) {
            final int rec = orders[0] + 4 + i * 328;
            assertEquals("record " + i + " orderId", i + 1L, b.getLong(rec));
            assertEquals("record " + i + " pendingClientOrderIdHigh (long 35)", 0L, b.getLong(rec + 35 * 8));
            assertEquals("record " + i + " pendingClientOrderIdLow (long 36)", 0L, b.getLong(rec + 36 * 8));
            assertEquals("record " + i + " protectionPrice (long 37)", engine.orders().orders().get(i + 1L).protectionPrice,
                    b.getLong(rec + 37 * 8));
        }
        // a nonzero pending id rides the image and restores; outside a replace window the restore checks refuse it (an
        // open window that names a new id is MoneySchemaV11ValuesTest's)
        engine.orders().orders().get(1L).pendingClientOrderIdHigh = 0x1111L;
        engine.orders().orders().get(1L).pendingClientOrderIdLow = 0x2222L;
        final byte[] marked = image(engine);
        final UnsafeBuffer m = new UnsafeBuffer(marked);
        final int rec = section(marked, BalanceSnapshotCodec.SECTION_ORDERS)[0] + 4;
        assertEquals(0x1111L, m.getLong(rec + 35 * 8));
        assertEquals(0x2222L, m.getLong(rec + 36 * 8));
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(marked), 0, marked.length, restored);
        assertEquals(0x1111L, restored.orders().orders().get(1L).pendingClientOrderIdHigh);
        assertEquals(0x2222L, restored.orders().orders().get(1L).pendingClientOrderIdLow);
        assertArrayEquals("the image is a function of state", marked, image(restored));
        assertRefused(marked, "carries a pending clientOrderId outside a replace window");
    }

    @Test
    public void aV8OrV7ImageIsRefused() {
        final byte[] image = image(story());
        new UnsafeBuffer(image).putLong(0, BalanceSnapshotCodec.LAYOUT_V8_TAG);
        assertRefused(image, "balance snapshot layout v8 (tag -8) refused: older than the previous layout;"
                + " this build reads only v10 and v9");
        new UnsafeBuffer(image).putLong(0, BalanceSnapshotCodec.LAYOUT_V7_TAG);
        assertRefused(image, "reads only v10 and v9");
    }

    /** Section 1: one account, every asset's pair, then one 20-byte record per hold (the seven orders' own). */
    @Test
    public void theHoldRecordIsOrderIdAssetIdRemaining() {
        final CoreEngine engine = story();
        final byte[] image = image(engine);
        final int[] accounts = section(image, BalanceSnapshotCodec.SECTION_ACCOUNTS);
        final int assets = com.openexchange.core.domain.Asset.count();
        assertEquals(20, BalanceSnapshotCodec.HOLD_BYTES);
        assertEquals(7, engine.account(1).holdCount());
        assertEquals(4 + 8 + 4 + assets * 16 + 4 + 7 * BalanceSnapshotCodec.HOLD_BYTES, accounts[1]);
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int firstHold = accounts[0] + 4 + 8 + 4 + assets * 16 + 4;
        assertEquals("orderId", 1L, b.getLong(firstHold));
        assertEquals("assetId", 0, b.getInt(firstHold + 8));
        assertEquals("remaining", engine.account(1).holdRemaining(1L), b.getLong(firstHold + 12));
        assertEquals("the next record starts 20 bytes on", 2L, b.getLong(firstHold + BalanceSnapshotCodec.HOLD_BYTES));
    }

    /** Section 8 body: configVersion, behaviorVersion, genesisId, then the ceiling. */
    private static final int CEILING_IN_SECTION_8 = 3 * 8;

    @Test
    public void sectionEightCarriesTheRecordedCeilingAndARestoreGivesItBack() {
        final CoreEngine engine = story();
        assertEquals("the story's config records the ceiling it sent", 12L, engine.coreConfig().recordedMaxWireVersion());
        final byte[] image = image(engine);
        final int[] config = section(image, BalanceSnapshotCodec.SECTION_CORE_CONFIG);
        assertEquals(12L, new UnsafeBuffer(image).getLong(config[0] + CEILING_IN_SECTION_8));
        final CoreEngine restored = restore(image);
        assertEquals(12L, restored.coreConfig().recordedMaxWireVersion());

        // a raised ceiling rides the image too
        raise(engine, 13);
        assertEquals(13L, engine.coreConfig().recordedMaxWireVersion());
        final byte[] raised = image(engine);
        assertEquals(13L, new UnsafeBuffer(raised).getLong(section(raised, BalanceSnapshotCodec.SECTION_CORE_CONFIG)[0]
                + CEILING_IN_SECTION_8));
        final CoreEngine onNextJar = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        onNextJar.coreConfig().setSupportedMaxWireVersion(13);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(raised), 0, raised.length, onNextJar);
        assertEquals(13L, onNextJar.coreConfig().recordedMaxWireVersion());
        assertArrayEquals("the image is a function of state", raised, image(onNextJar));
    }

    @Test
    public void aRestoredCeilingAboveThisJarRestoresThenStopsTheNode() {
        final CoreEngine engine = story();
        raise(engine, 13);
        final byte[] raised = image(engine);
        final CoreEngine onThisJar = new CoreEngine(com.openexchange.core.TestClusterTime.US); // supports money-schema 12 at most
        final List<String> stops = new java.util.ArrayList<>();
        onThisJar.setConfigFailFast(() -> stops.add(onThisJar.coreConfig().crossCheck()));
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(raised), 0, raised.length, onThisJar);
        assertEquals("the restore itself succeeds: the ceiling is replicated state", 13L,
                onThisJar.coreConfig().recordedMaxWireVersion());
        assertEquals("then the node-local check stops this node, once",
                List.of("recorded maxWireVersion=13 is above this jar's money-schema version 12"), stops);
    }

    @Test
    public void aCeilingOutsideTheRangeIsRefused() {
        final byte[] image = image(story());
        final int at = section(image, BalanceSnapshotCodec.SECTION_CORE_CONFIG)[0] + CEILING_IN_SECTION_8;
        for (final long bad : new long[] {10L, 11L, 65_535L, 0L, -1L}) {
            final byte[] copy = image.clone();
            new UnsafeBuffer(copy).putLong(at, bad);
            assertRefused(copy, "balance snapshot CORE_CONFIG: maxWireVersion=" + bad + " must be in [12, 65534]");
        }
        for (final long good : new long[] {12L, 65_534L}) {
            final byte[] copy = image.clone();
            new UnsafeBuffer(copy).putLong(at, good);
            final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
            restored.coreConfig().setSupportedMaxWireVersion(65_534);
            BalanceSnapshotCodec.deserialize(new UnsafeBuffer(copy), 0, copy.length, restored);
            assertEquals(good, restored.coreConfig().recordedMaxWireVersion());
        }
    }

    /** Section 8 after its four longs and the market count: the first market record starts with its marketId. */
    private static final int FIRST_MARKET_ID_IN_SECTION_8 = 4 * 8 + 4;

    @Test
    public void aCorruptMarketIdIsRefusedBeforeAnythingIsInstalled() {
        final byte[] image = image(story());
        final int at = section(image, BalanceSnapshotCodec.SECTION_CORE_CONFIG)[0] + FIRST_MARKET_ID_IN_SECTION_8;
        assertEquals("the story's first market", 1, new UnsafeBuffer(image).getInt(at));
        for (final int bad : new int[] {6, Integer.MAX_VALUE - 1, Integer.MAX_VALUE}) {
            final byte[] copy = image.clone();
            new UnsafeBuffer(copy).putInt(at, bad);
            assertRefused(copy, "balance snapshot CORE_CONFIG: marketId " + bad + " above 5");
        }
    }

    /** Section 4 after its market count: slot {@code id}'s record; its priceCollarBps sits after 12 longs. */
    private static int collarAt(final byte[] image, final int id) {
        return section(image, BalanceSnapshotCodec.SECTION_MARKET_STATE)[0] + 4
                + id * com.openexchange.core.application.engine.order.MarketRisk.SNAPSHOT_BYTES + 12 * 8;
    }

    @Test
    public void aCollarOutsideZeroToTenThousandBpsInAnImageIsRefused() {
        final byte[] image = image(story());
        final int at = collarAt(image, 1);
        final int recorded = new UnsafeBuffer(image).getInt(at);
        assertTrue("the story's market 1 collar is a valid bps value: " + recorded, recorded >= 0 && recorded <= 10_000);
        for (final int bad : new int[] {10_001, Integer.MAX_VALUE, -1, Integer.MIN_VALUE}) {
            final byte[] copy = image.clone();
            new UnsafeBuffer(copy).putInt(at, bad);
            assertRefused(copy, "balance snapshot MARKET_STATE section: market 1 carries an invalid risk record "
                    + "(priceCollarBps " + bad);
        }
        final byte[] edge = image.clone();
        new UnsafeBuffer(edge).putInt(at, 10_000);
        restore(edge); // exactly 100% is a valid collar
    }

    /** The ACCEPT that raises the ceiling: the recorded config, one version on, with {@code to} as its ceiling. */
    private static void raise(final CoreEngine engine, final long to) {
        engine.coreConfig().setSupportedMaxWireVersion((int) to);
        final com.openexchange.core.domain.commands.CoreConfigCommand r = engine.coreConfig().recorded();
        final com.openexchange.core.domain.commands.CoreConfigCommand c =
                CoreScenarioRunner.coreConfigFor(r.configVersion + 1, r.behaviorVersion, 1L, 1L, 1L, 0L, 77L);
        c.genesisId = r.genesisId;
        c.markets = r.markets.clone();
        c.assets = r.assets.clone();
        c.maxWireVersion = to;
        engine.applyCoreConfig(c, engine.getLastLogTime());
    }

    @Test
    public void anImageWithoutTheNewSectionsIsRefused() {
        final byte[] image = image(story());
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int countAt = 8 + 7 * 8 + 1 + 1;
        final int[] ring = section(image, BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING);
        final byte[] noRing = Arrays.copyOf(image, ring[0] - 6);
        new UnsafeBuffer(noRing).putInt(countAt, b.getInt(countAt) - 1);
        assertRefused(noRing, "no ORDER_EVENT_RING section (14)");
        final int[] limits = section(image, BalanceSnapshotCodec.SECTION_LIMITS);
        final byte[] neither = Arrays.copyOf(image, limits[0] - 6);
        new UnsafeBuffer(neither).putInt(countAt, b.getInt(countAt) - 2);
        assertRefused(neither, "no LIMITS section (13)");
    }

    @Test
    public void aRingThatDisagreesWithTheImageIsRefused() {
        final byte[] image = image(story());
        final int[] ring = section(image, BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING);
        final int[] limits = section(image, BalanceSnapshotCodec.SECTION_LIMITS);

        byte[] bad = image.clone();
        new UnsafeBuffer(bad).putInt(ring[0], 6); // capacity differs from the limits record
        assertRefused(bad, "ORDER_EVENT_RING section: capacity 6 (limits 5)");

        bad = image.clone();
        new UnsafeBuffer(bad).putLong(ring[0] + 4, 2L); // the records would not end at the image's eventSeq
        assertRefused(bad, "ORDER_EVENT_RING section");

        bad = image.clone();
        new UnsafeBuffer(bad).putLong(ring[0] + 16 + OrderEventRing.RECORD_BYTES, 99L, java.nio.ByteOrder.LITTLE_ENDIAN);
        assertRefused(bad, "record 1 carries eventSeq 99, expected 4");

        bad = image.clone();
        new UnsafeBuffer(bad).putInt(limits[0] + 16, 0); // a per-user cap below 1
        assertRefused(bad, "LIMITS section");

        bad = image.clone();
        new UnsafeBuffer(bad).putLong(limits[0] + 8, 0L); // a TTL below 1
        assertRefused(bad, "LIMITS section");
    }

    @Test
    public void aGenesisImageCarriesTheDefaultRecordAndAnEmptyRing() {
        final byte[] image = image(new CoreEngine(com.openexchange.core.TestClusterTime.US));
        final UnsafeBuffer b = new UnsafeBuffer(image);
        final int[] limits = section(image, BalanceSnapshotCodec.SECTION_LIMITS);
        assertEquals(0L, b.getLong(limits[0]));
        assertEquals(900_000L, b.getLong(limits[0] + 8));
        assertEquals(256, b.getInt(limits[0] + 16));
        assertEquals(65_536, b.getInt(limits[0] + 20));
        final int[] ring = section(image, BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING);
        assertEquals("an empty ring is its head alone", BalanceSnapshotCodec.ORDER_EVENT_RING_HEAD_BYTES, ring[1]);
        assertEquals(1L, b.getLong(ring[0] + 4));
        assertArrayEquals(image, image(restore(image)));
    }
}
