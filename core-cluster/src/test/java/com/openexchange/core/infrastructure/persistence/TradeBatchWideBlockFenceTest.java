// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.HexFormat;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Finding, pinned (found while building {@link AdversarialFrameFuzzTest}): with a gate that admitted a wider root or
 * entry block, the MeJournalTradeBatch (62) handler checked the raw {@code takerIsBuy} bytes at the generated offsets
 * while the decoder read the frame's own, so a poisoned flag could pass and a valid batch could be dropped. The gate
 * now takes exactly the layout of the header's version: a 62 in a wider block, valid or poisoned, is refused as a
 * frame shape before any byte of it is read, and nothing of it applies.
 */
public class TradeBatchWideBlockFenceTest {

    private static final long ONE = 100_000_000L;

    /** The journalSeq the book's two acks leave the cursor at: the batch's entries are the exactly-next two. */
    private static final long BOOK_CURSOR = 3L;

    /**
     * Two trades whose price and quantity low bytes are 0x00, so a misplaced bool check reads valid bytes, between the
     * book's BUY (order 1, user 1, leg 101) and SELL (order 2, user 2, leg 202); journalSeq 4 and 5 of the bound epoch.
     */
    private static byte[] canonicalBatch() {
        return new CoreFrameEncoders().tradeBatch(List.of(
                new CoreFrameEncoders.Trade(4, 1, 1, 101, 1, 202, 2, 100 * ONE, 256L * 1_000_000L, true, 1, 1, 2, 4),
                new CoreFrameEncoders.Trade(5, 2, 1, 101, 1, 202, 2, 100 * ONE, 256L * 1_000_000L, true, 1, 1, 2, 5)));
    }

    private static int u16(final byte[] b, final int at) {
        return (b[at] & 0xFF) | (b[at + 1] & 0xFF) << 8;
    }

    /**
     * A replica past the behaviour-4 genesis and the ME's FRESH bind, with the book the batch trades: user 1 BUY 100 x 6
     * (order 1) and user 2 SELL 100 x 6 (order 2), both acked by the ME (legs 101 and 202, journalSeq 2 and 3).
     */
    private static FrameReplica booted() {
        final FrameReplica r = new FrameReplica();
        com.openexchange.core.determinism.V3Genesis.boot(r.engine, 1_000L);
        final CoreFrameEncoders enc = new CoreFrameEncoders();
        send(r, enc.gate(1, 0, true));
        send(r, enc.deposit(2, 1, 0, 1_000L * ONE, 0xD0L, 1));
        send(r, enc.deposit(3, 2, 1, 10L * ONE, 0xD0L, 2));
        send(r, enc.create(4, 1, 0, 0xB00CL, 3, 1, 0, 0, 0, 100 * ONE, 6 * ONE, 0, 0, 0, 0, 0));
        send(r, enc.create(5, 2, 0, 0xB00CL, 4, 1, 1, 0, 0, 100 * ONE, 6 * ONE, 0, 0, 0, 0, 0));
        send(r, enc.outcome(2, 1, 0, 1, 1, 0, 100 * ONE, 6 * ONE, 0, 1, 0, 0, 0, 1_000L, 101, 0, 0, 2));
        send(r, enc.outcome(3, 2, 0, 2, 2, 0, 100 * ONE, 6 * ONE, 0, 1, 0, 0, 1, 1_000L, 202, 0, 0, 3));
        final var buy = r.engine.orders().orders().get(1L);
        final var sell = r.engine.orders().orders().get(2L);
        if (r.engine.feed().lastAppliedJournalSeq() != BOOK_CURSOR || buy == null || buy.currentLegId != 101 || sell == null
                || sell.currentLegId != 202) {
            throw new IllegalStateException("fixture: the book is not acked: " + r.rendered(0));
        }
        return r;
    }

    private static void send(final FrameReplica r, final byte[] frame) {
        r.dispatchRaw(new UnsafeBuffer(frame), 0, frame.length, 0, 1_000L);
    }

    /** {@link #booted}, then {@code frame}. */
    private static FrameReplica dispatched(final byte[] frame) {
        final FrameReplica r = booted();
        r.dispatchRaw(new UnsafeBuffer(frame), 0, frame.length, 0, 1_000L);
        return r;
    }

    @Test
    public void poisonedTakerIsBuyInAWiderBlockIsADecodeReject() {
        final byte[] wide = FrameMutator.widen(canonicalBatch(), 8); // root block 0 -> 8, entries 101 -> 109
        final int group = FrameMutator.HEADER + u16(wide, 0);
        final int entry = u16(wide, group);
        final int flag = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.TradesDecoder.takerIsBuyEncodingOffset();
        wide[group + 4 + flag] = 7;          // trades[0].takerIsBuy = 7
        wide[group + 4 + entry + flag] = 9;  // trades[1].takerIsBuy = 9
        final FrameReplica r = dispatched(wide);
        final String hex = HexFormat.of().formatHex(wide);
        assertEquals("no apply fault", 0, r.demuxer.applyErrorCount());
        assertEquals("a wider block is refused as a frame shape; frame " + hex + " applied as " + r.rendered(0),
                1, r.demuxer.frameShapeRejectCount());
        assertEquals("no trade of a poisoned batch is applied", 0, r.engine.getLastAppliedTradeId());
        assertEquals("the cursor did not move", BOOK_CURSOR, r.engine.feed().lastAppliedJournalSeq());
        final List<String> emitted = r.rendered(booted().eventCount());
        for (final String e : emitted) {
            // the poisoned exactly-next entry latches the feed (5.4); nothing else is emitted
            assertTrue("only the refusal answer: " + emitted, e.startsWith("ORDERREJECT corr=0 u=0 order=0 market=0 ref=62"
                    + " reason=INVALID"));
        }
    }

    @Test
    public void aValidBatchInAWiderBlockIsRefusedAndTheCanonicalOneApplies() {
        final byte[] canonical = canonicalBatch();
        final FrameReplica plain = dispatched(canonical);
        assertEquals("the canonical batch applies", 0, plain.demuxer.decodeRejectCount());
        assertEquals(BOOK_CURSOR + 2, plain.engine.feed().lastAppliedJournalSeq());
        assertEquals("both trades applied", 2L, plain.engine.getLastAppliedTradeId());
        for (final byte[] wide : List.of(FrameMutator.widen(canonical, 16), FrameMutator.widen(canonical, 8, 0),
                FrameMutator.widen(canonical, 0, 1))) {
            final FrameReplica widened = dispatched(wide);
            final String hex = HexFormat.of().formatHex(wide);
            assertEquals("refused as a frame shape: " + hex, 1, widened.demuxer.frameShapeRejectCount());
            assertEquals("nothing applied: " + hex, BOOK_CURSOR, widened.engine.feed().lastAppliedJournalSeq());
            assertEquals(0, widened.engine.getLastAppliedTradeId());
            widened.dispatchRaw(new UnsafeBuffer(canonical), 0, canonical.length, 0, 1_000L);
            assertEquals("the canonical batch still applies after the refusal", BOOK_CURSOR + 2,
                    widened.engine.feed().lastAppliedJournalSeq());
        }
    }
}
