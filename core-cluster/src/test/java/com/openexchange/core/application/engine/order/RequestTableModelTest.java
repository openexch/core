// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.LongWork;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The request table against the HashMap version it replaces: same answers, same listing, and no operation that pays for the size. */
public class RequestTableModelTest {

    private static final KeyHash A = new KeyHash(1L, 2L);
    private static final KeyHash B = new KeyHash(-77L, 0x123456789ABCDEFL);

    /** The rows as snapshot section 6 writes them. */
    private static byte[] image(final long nextSeq, final int size, final Consumer<Consumer<RequestTable.Entry>> rows) {
        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        final DataOutputStream out = new DataOutputStream(bytes);
        try {
            out.writeLong(nextSeq);
            out.writeInt(size);
        } catch (final IOException impossible) {
            throw new AssertionError(impossible);
        }
        rows.accept(e -> {
            try {
                for (final long v : new long[] {e.userId, e.high, e.low, e.requestSeq, e.fingerprint, e.expiresAtUs, e.orderId}) {
                    out.writeLong(v);
                }
                out.writeByte(e.kind);
                out.writeByte(e.reason);
            } catch (final IOException impossible) {
                throw new AssertionError(impossible);
            }
        });
        return bytes.toByteArray();
    }

    private static byte[] image(final RequestTable t) {
        return image(t.nextRequestSeq(), t.size(), t::forEachOrdered);
    }

    private static byte[] image(final HashMapRequestTable t) {
        return image(t.nextRequestSeq(), t.size(), t::forEachOrdered);
    }

    private static RequestTable restored(final RequestTable from, final KeyHash hash) {
        final RequestTable to = new RequestTable(RowIndex.STEP, hash);
        to.setNextRequestSeq(from.nextRequestSeq());
        from.forEachOrdered(to::restore);
        return to;
    }

    @Test
    public void longRandomRunsMatchTheHashMapVersion() {
        for (long seed = 1; seed <= 12; seed++) {
            final Random random = new Random(seed);
            final HashMapRequestTable old = new HashMapRequestTable();
            RequestTable table = new RequestTable(RowIndex.STEP, A);
            final ArrayDeque<Long> live = new ArrayDeque<>();
            final int users = seed % 3 == 0 ? 5_000 : 40;
            final boolean repeats = seed % 2 == 0; // a live key put again, as only a broken image could
            final int ids = repeats ? 50 : 10_000;
            for (int i = 0; i < 60_000; i++) {
                final long user = 1 + random.nextInt(users);
                final long high = random.nextInt(3) - 1;
                final long low = random.nextInt(ids) - ids / 2;
                final boolean draining = i / 10_000 % 3 == 2; // grow, grow, drain, regrow
                if (!repeats && old.get(user, high, low) != null) {
                    assertEquals(old.get(user, high, low), table.get(user, high, low));
                } else if (random.nextInt(100) < (draining ? 15 : 65)) {
                    final int kind = 1 + random.nextInt(6);
                    final long fingerprint = random.nextLong();
                    final int reason = random.nextInt(3) == 0 ? random.nextInt(256) : 0;
                    final long seq = table.put(user, high, low, fingerprint, i, kind, i * 3L, reason);
                    assertEquals(old.put(user, high, low, fingerprint, i, kind, i * 3L, reason).requestSeq, seq);
                    assertTrue(table.lastMoves() <= RowIndex.MOST_MOVES);
                    live.add(seq);
                } else if (!live.isEmpty()) {
                    // mostly the oldest, sometimes the newest or one that is gone
                    final int pick = random.nextInt(10);
                    final long seq = pick == 0 ? live.pollLast() : pick == 1 ? random.nextInt(i + 1) : live.pollFirst();
                    assertEquals(old.expire(seq) != null, table.expire(seq));
                }
                assertEquals(old.get(user, high, low), table.get(user, high, low));
                assertEquals("seed " + seed + " op " + i, old.size(), table.size());
                if (i % 5_000 == 4_999) {
                    assertArrayEquals("seed " + seed + " op " + i, image(old), image(table));
                    assertArrayEquals("another secret, same bytes", image(old), image(restored(table, B)));
                    if (!repeats) { // a restore is the same table, so the run goes on in it
                        table = restored(table, i % 2 == 0 ? A : B);
                    }
                }
            }
        }
    }

    @Test
    public void aRepeatedKeyOrSeqInAnImageBehavesAsItDid() {
        for (long seed = 1; seed <= 300; seed++) {
            final Random random = new Random(seed);
            final HashMapRequestTable old = new HashMapRequestTable();
            final RequestTable table = new RequestTable(RowIndex.STEP, A);
            final int seqs = seed % 2 == 0 ? 12 : 400; // in one frame, and over frames on both sides of zero
            for (int i = 0; i < 400; i++) {
                if (random.nextInt(3) > 0) {
                    final RequestTable.Entry e = new RequestTable.Entry();
                    e.userId = 1 + random.nextInt(2);
                    e.low = random.nextInt(4);
                    e.requestSeq = random.nextInt(seqs) - seqs / 4;
                    e.kind = (byte) (1 + random.nextInt(6));
                    e.orderId = i;
                    old.restore(e);
                    table.restore(e);
                } else {
                    final long seq = random.nextInt(seqs) - seqs / 4;
                    assertEquals(old.expire(seq) != null, table.expire(seq));
                }
                assertArrayEquals("seed " + seed + " op " + i, image(old), image(table));
            }
        }
    }

    @Test
    public void anEntryHandedOutNeverChanges() {
        final RequestTable table = new RequestTable();
        final long seq = table.put(1, 2, 3, 4, 5, RequestTable.KIND_CREATE, 6, 7);
        final RequestTable.Entry held = table.get(1, 2, 3);
        final List<RequestTable.Entry> listed = new ArrayList<>();
        table.forEachOrdered(listed::add);
        assertTrue(table.expire(seq));
        table.put(9, 9, 9, 9, 9, RequestTable.KIND_CANCEL, 9, 9); // takes the freed row
        assertNull(table.get(1, 2, 3));
        assertNotNull(table.get(9, 9, 9));
        assertEquals(1, held.userId);
        assertEquals(seq, held.requestSeq);
        assertEquals(6, held.orderId);
        assertEquals(7, held.reason);
        assertEquals(held, listed.get(0));
    }

    /** The sort is most of the time an image of many requests takes: it serves the client, and ends when that one ends it. */
    @Test
    public void theSortServesTheClientAndCanBeEnded() {
        final RequestTable table = new RequestTable(RowIndex.STEP, A);
        final Random random = new Random(1);
        for (int i = 0; i < 100_000; i++) {
            table.put(1 + random.nextInt(500), random.nextInt(3) - 1, i, i, i, RequestTable.KIND_CREATE, i, 0);
        }
        final byte[] plain = image(table);
        final int[] calls = {0};
        final byte[][] served = {null};
        LongWork.serving(() -> calls[0]++, () -> served[0] = image(table));
        assertArrayEquals("the same bytes", plain, served[0]);
        assertEquals("the rows, and 17 passes over them", 18 * (100_000 / 16_384), calls[0]);

        final IllegalStateException end = new IllegalStateException("time is up");
        calls[0] = 0;
        assertThrows(IllegalStateException.class, () -> LongWork.serving(() -> {
            if (++calls[0] == 20) {
                throw end;
            }
        }, () -> image(table)));
        assertEquals("nothing goes on after it", 20, calls[0]);
        assertArrayEquals("an ended sort leaves the table as it was", plain, image(table));
    }

    private static int mostMoves(final int step) {
        final RequestTable table = new RequestTable(step, A);
        int most = 0;
        for (int i = 0; i < 300_000; i++) {
            table.put(i, 0, i, 0, 0, RequestTable.KIND_CREATE, i, 0);
            most = Math.max(most, table.lastMoves());
        }
        return most;
    }

    @Test
    public void growthMovesAFewRowsPerRequest() {
        assertTrue(mostMoves(RowIndex.STEP) <= RowIndex.MOST_MOVES);
    }

    @Test
    public void controlWithoutTheBoundOneRequestMovesTheTable() {
        assertTrue(mostMoves(Integer.MAX_VALUE) > 50_000);
    }
}
