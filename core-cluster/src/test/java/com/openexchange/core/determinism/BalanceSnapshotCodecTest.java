// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.determinism;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.Account;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Round-trip fidelity for the v4 snapshot payload (layout page
 * the contract): {@code deserialize(serialize(state))} restores an
 * identical engine, every scalar rides, sections are tagged and length-delimited, and anything this
 * build did not write (older layouts, unknown sections, foreign flags) is refused rather than guessed.
 */
public class BalanceSnapshotCodecTest {

    private static final int N = Asset.count();

    /**
     * Past the behaviour-4 genesis: a SELL 1.5 BTC (order 1) and a BUY 2 BTC at 60000 (order 2), a partial trade so a
     * residual hold and a nonzero high-water both exist, plus an external hold (a negative orderId) of user 300.
     */
    private static CoreEngine engineWithState() {
        CoreScenarioRunner r = CoreScenarioRunner.newRunner();
        r.execAll(List.of(
                "CLOCK 5000",
                "V3GENESIS",
                "GATE market=0 open=1",
                "DEPOSIT u=100 asset=1 amt=2.0",
                "DEPOSIT u=200 asset=0 amt=200000.0",
                "DEPOSIT u=300 asset=2 amt=10.0",
                "CREATE u=100 market=1 side=1 type=0 px=60000.0 qty=1.5 rid=1",
                "CREATE u=200 market=1 side=0 type=0 px=60000.0 qty=2.0 rid=2",
                "HOLD order=-3 u=300 asset=2 amt=4.0",
                "MEOUTCOME order=1 kind=0 attempt=0 result=0 leg=101 seq=2 jseq=2 epoch=24301",
                "MEOUTCOME order=2 kind=0 attempt=0 result=0 leg=102 seq=3 jseq=3 epoch=24301",
                "METRADE id=1 market=1 taker=2 maker=1 px=60000.0 qty=1.0 takerBuy=1 seq=4 jseq=4 epoch=24301"));
        final CoreEngine e = r.engine();
        if (e.getLastAppliedTradeId() != 1L || e.account(200).holdCount() != 1 || e.account(300).holdCount() != 1) {
            throw new AssertionError("fixture: the trade settled and the three holds exist");
        }
        return e;
    }

    private static int serialize(CoreEngine e, ExpandableArrayBuffer buf) {
        return BalanceSnapshotCodec.serialize(e, buf);
    }

    @Test
    public void roundTripPreservesFullState() {
        CoreEngine orig = engineWithState();
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        int len = serialize(orig, buf);
        assertEquals("the v8 tag leads the payload", BalanceSnapshotCodec.LAYOUT_V8_TAG, buf.getLong(0));

        CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.Decoded d = BalanceSnapshotCodec.deserialize(buf, 0, len, restored);
        assertEquals("bytesConsumed", len, d.bytesConsumed);
        assertEquals("accountCount", orig.accountCount(), restored.accountCount());
        assertSameState(orig, restored);
    }

    @Test
    public void everyScalarRides() {
        CoreEngine orig = engineWithState();
        orig.setConsumePosition(123456789L);
        orig.setJournalSeq(4242L);
        orig.setMoneyJournalEnabled(true);
        orig.setLastLogTime(777_000L);
        orig.setNextOrderId(91L);
        // the event ring retains the orders' events, so eventSeq is the ring's own (an arbitrary one names no retained event)
        final long eventSeq = orig.getEventSeq();
        assertTrue("the fixture emitted order events", eventSeq > 0);
        orig.setDispatchSeq(93L);

        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        int len = serialize(orig, buf);
        CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.Decoded d = BalanceSnapshotCodec.deserialize(buf, 0, len, restored);

        assertEquals(1L, restored.getLastAppliedTradeId());
        assertEquals(123456789L, restored.getConsumePosition());
        assertEquals(4242L, restored.getJournalSeq());
        assertTrue(restored.isMoneyJournalEnabled());
        assertEquals(777_000L, restored.getLastLogTime());
        assertEquals(91L, restored.getNextOrderId());
        assertEquals(eventSeq, restored.getEventSeq());
        assertEquals(93L, restored.getDispatchSeq());
        assertEquals(4242L, d.journalSeq);
        assertEquals(len, d.bytesConsumed);
    }

    @Test
    public void journalEnabledSurvivesRoundTripBothWays() {
        for (final boolean enabled : new boolean[] {true, false}) {
            CoreEngine orig = engineWithState();
            orig.setMoneyJournalEnabled(enabled);
            ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
            int len = serialize(orig, buf);
            CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
            BalanceSnapshotCodec.deserialize(buf, 0, len, restored);
            assertEquals("journalEnabled=" + enabled, enabled, restored.isMoneyJournalEnabled());
        }
    }

    @Test
    public void deserializeHonoursNonZeroOffsetAndSerializeWritesAtOffset() {
        CoreEngine orig = engineWithState();
        ExpandableArrayBuffer at0 = new ExpandableArrayBuffer();
        int len = serialize(orig, at0);
        ExpandableArrayBuffer at64 = new ExpandableArrayBuffer();
        int len64 = BalanceSnapshotCodec.serialize(orig, at64, 64);
        assertEquals("payload length is offset-independent", len, len64);
        for (int i = 0; i < len; i++) {
            assertEquals("byte " + i, at0.getByte(i), at64.getByte(64 + i));
        }
        CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.Decoded d = BalanceSnapshotCodec.deserialize(at64, 64, len, restored);
        assertEquals(len, d.bytesConsumed);
        assertSameState(orig, restored);
    }

    // ---- refusals: this build reads exactly what it writes ----

    @Test
    public void olderLayoutTagsAreRefused() {
        for (final long tag : new long[] {-3L, -2L}) {
            ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
            int p = 0;
            buf.putLong(p, tag); p += 8;
            buf.putLong(p, 7L); p += 8;            // lastAppliedTradeId
            buf.putLong(p, 1L); p += 8;            // consumePosition
            buf.putLong(p, 0L); p += 8;            // journalSeq
            if (tag == -3L) { buf.putByte(p, (byte) 0); p += 1; }
            buf.putInt(p, 0); p += 4;              // numAccounts
            final int length = p;
            final IllegalStateException e = assertThrows("tag " + tag, IllegalStateException.class,
                    () -> BalanceSnapshotCodec.deserialize(buf, 0, length, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
            assertTrue(e.getMessage(), e.getMessage().contains("layout"));
        }
    }

    @Test
    public void anUntaggedV1ImageIsRefusedNotGuessed() {
        // v1 started with lastAppliedTradeId (never negative); it used to be accepted with journalSeq=0.
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        buf.putLong(0, 7L);
        buf.putLong(8, 123L);
        buf.putInt(16, 0);
        assertThrows(IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(buf, 0, 20, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
    }

    @Test
    public void anUnknownSectionIsRefused() {
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        int len = serialize(engineWithState(), buf);
        // Append a section id this build does not know, with a well-formed length.
        final int sectionCountOffset = sectionCountOffset();
        final int count = buf.getInt(sectionCountOffset);
        buf.putInt(sectionCountOffset, count + 1);
        buf.putShort(len, (short) 99);
        buf.putInt(len + 2, 8);
        buf.putLong(len + 6, 0xDEADBEEFL);
        final int total = len + 6 + 8;
        final IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(buf, 0, total, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
        assertTrue(e.getMessage(), e.getMessage().contains("section"));
    }

    @Test
    public void theFeedStateAndMeLinkSectionsAreWrittenIffConfiguredAndRefusedWithoutAConfig() {
        // Sections 10 (FEED_STATE), 11 (ME_LINK) and 12 (FEED_HALTS) are written iff a CoreConfig is recorded (behaviour
        // 4: the genesis) and refused in an image without one (the configured rows live in FeedStateSnapshotTest and
        // MeLinkSnapshotTest). Under behaviour 4 only, the image without a CoreConfig is the virgin node's.
        assertEquals(10, BalanceSnapshotCodec.SECTION_FEED_STATE);
        assertEquals(11, BalanceSnapshotCodec.SECTION_ME_LINK);
        final java.util.Set<Short> configured = new java.util.TreeSet<>();
        final ExpandableArrayBuffer cbuf = new ExpandableArrayBuffer();
        final int clen = serialize(engineWithState(), cbuf);
        for (int i = 0, pos = sectionCountOffset() + 4, n = cbuf.getInt(sectionCountOffset()); i < n; i++) {
            configured.add(cbuf.getShort(pos));
            pos += 6 + cbuf.getInt(pos + 2);
            if (i == n - 1) {
                assertEquals("the walk covers the whole configured image", clen, pos);
            }
        }
        assertTrue("a configured image writes sections 10, 11 and 12: " + configured, configured.containsAll(java.util.List.of(
                BalanceSnapshotCodec.SECTION_FEED_STATE, BalanceSnapshotCodec.SECTION_ME_LINK, BalanceSnapshotCodec.SECTION_FEED_HALTS)));
        for (final short reserved : new short[] {BalanceSnapshotCodec.SECTION_FEED_STATE, BalanceSnapshotCodec.SECTION_ME_LINK}) {
            ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
            int len = serialize(new CoreEngine(com.openexchange.core.TestClusterTime.US), buf); // no CoreConfig recorded
            // the serializer writes neither: walk the section headers
            final int count = buf.getInt(sectionCountOffset());
            int pos = sectionCountOffset() + 4;
            int limitsAt = -1; // where section 13 starts: the reserved ids sit below it
            for (int i = 0; i < count; i++) {
                final short id = buf.getShort(pos);
                if (id == BalanceSnapshotCodec.SECTION_LIMITS) {
                    limitsAt = pos;
                }
                assertTrue("section " + id + " of an image without a CoreConfig is below 10, or the limits record or the event ring",
                        id < BalanceSnapshotCodec.SECTION_FEED_STATE || id == BalanceSnapshotCodec.SECTION_LIMITS
                                || id == BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING);
                pos += 6 + buf.getInt(pos + 2);
            }
            assertEquals("the walk covers the whole image", len, pos);
            assertTrue("layout v8 writes the limits record", limitsAt > 0);
            // an image carrying the reserved section (ascending, well-formed length) is refused: spliced in before 13
            final int body = reserved == BalanceSnapshotCodec.SECTION_FEED_STATE ? 92 : 16; // well-formed heads: 92 and 16 bytes
            final byte[] rest = new byte[len - limitsAt];
            buf.getBytes(limitsAt, rest);
            buf.putInt(sectionCountOffset(), count + 1);
            buf.putShort(limitsAt, reserved);
            buf.putInt(limitsAt + 2, body);
            buf.setMemory(limitsAt + 6, body, (byte) 0);
            buf.putBytes(limitsAt + 6 + body, rest);
            final int total = len + 6 + body;
            final IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> BalanceSnapshotCodec.deserialize(buf, 0, total, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
            assertTrue(e.getMessage(), e.getMessage().contains("section id " + reserved)
                    || (reserved == BalanceSnapshotCodec.SECTION_FEED_STATE && e.getMessage().contains("FEED_STATE"))
                    || (reserved == BalanceSnapshotCodec.SECTION_ME_LINK && e.getMessage().contains("ME_LINK section (11)")));
        }
    }

    @Test
    public void aSectionWhoseLengthDoesNotMatchItsContentIsRefused() {
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        int len = serialize(engineWithState(), buf);
        final int firstSectionLengthOffset = sectionCountOffset() + 4 + 2;
        buf.putInt(firstSectionLengthOffset, buf.getInt(firstSectionLengthOffset) + 1);
        assertThrows(IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(buf, 0, len, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
    }

    @Test
    public void anUnknownFlagBitIsRefused() {
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        int len = serialize(engineWithState(), buf);
        final int flagsOffset = 8 + 7 * 8;
        buf.putByte(flagsOffset, (byte) (buf.getByte(flagsOffset) | 0x40));
        assertThrows(IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(buf, 0, len, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
    }

    /** Layout v8: the limits record and the event ring are mandatory, so an image with no sections is not an image. */
    @Test
    public void anImageWithNoSectionsIsRefused() {
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        int p = 0;
        buf.putLong(p, BalanceSnapshotCodec.LAYOUT_V8_TAG); p += 8;
        for (int i = 0; i < 7; i++) { buf.putLong(p, 0L); p += 8; }
        buf.putByte(p, (byte) 0); p += 1;
        buf.putByte(p, BalanceSnapshotCodec.UNIT_MICROSECONDS); p += 1;
        buf.putInt(p, 0); p += 4;
        final int length = p;
        final IllegalStateException refused = assertThrows(IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(buf, 0, length, new CoreEngine(com.openexchange.core.TestClusterTime.US)));
        assertTrue(refused.getMessage(), refused.getMessage().contains("no LIMITS section (13)"));
    }

    /** A genesis image (no account, the default limits record, an empty ring) restores to an empty ledger. */
    @Test
    public void aGenesisImageIsAnEmptyLedger() {
        ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int length = serialize(new CoreEngine(com.openexchange.core.TestClusterTime.US), buf);
        CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.Decoded d = BalanceSnapshotCodec.deserialize(buf, 0, length, restored);
        assertEquals(0, restored.accountCount());
        assertEquals(length, d.bytesConsumed);
    }

    /** Offset of {@code sectionCount}: tag (8) + 7 scalars (56) + flags (1) + cluster time unit (1). */
    private static int sectionCountOffset() {
        return 8 + 7 * 8 + 1 + 1;
    }

    private static void assertSameState(CoreEngine a, CoreEngine b) {
        assertEquals(a.getLastAppliedTradeId(), b.getLastAppliedTradeId());
        assertEquals(a.getConsumePosition(), b.getConsumePosition());
        assertEquals(a.getJournalSeq(), b.getJournalSeq());
        assertEquals(a.getLastLogTime(), b.getLastLogTime());
        assertEquals(a.accountCount(), b.accountCount());
        a.forEachAccount(acc -> {
            Account bacc = b.account(acc.userId());
            assertNotNull("missing account " + acc.userId(), bacc);
            for (int as = 0; as < N; as++) {
                assertEquals("available user " + acc.userId() + " asset " + as, acc.available(as), bacc.available(as));
                assertEquals("locked user " + acc.userId() + " asset " + as, acc.locked(as), bacc.locked(as));
            }
            assertEquals("holdCount user " + acc.userId(), acc.holdCount(), bacc.holdCount());
            acc.forEachHold((orderId, assetId, remaining, oms) -> {
                assertEquals("hold asset " + orderId, assetId, bacc.holdAssetId(orderId));
                assertEquals("hold remaining " + orderId, remaining, bacc.holdRemaining(orderId));
                assertEquals("hold omsManagedRelease " + orderId, oms, bacc.isOmsManagedRelease(orderId));
            });
        });
    }
}
