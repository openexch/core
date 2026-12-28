// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The index that grows a bucket at a time: right at every moment of a split, and bounded for any set of hashes. */
public class RowIndexTest {

    /** Rows named by their key: row r holds key r. */
    private static RowIndex index(final int step) {
        return new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return row == a;
            }
        };
    }

    @Test
    public void everyLookupIsRightAfterEveryInsertAndRemove() {
        // hash masks from "all equal" to "all bits": long chains keep a split pending over many operations
        for (final int mask : new int[] {0, 1, 0x30, 0xFF, -1}) {
            for (long seed = 1; seed <= 4; seed++) {
                final Random random = new Random(seed);
                final RowIndex index = index(RowIndex.STEP);
                final Map<Integer, Integer> model = new HashMap<>();
                final int rows = 600;
                for (int i = 0; i < 6_000; i++) {
                    final int row = 1 + random.nextInt(rows);
                    final int hash = (row * 0x9E3779B9) & mask;
                    final boolean removing = random.nextInt(100) < (i / 1_000 % 2 == 0 ? 20 : 70);
                    if (model.containsKey(row)) {
                        if (removing) {
                            index.remove(row, model.get(row));
                            model.remove(row);
                        }
                    } else if (!removing) {
                        index.insert(row, hash);
                        model.put(row, hash);
                        assertTrue(index.lastMoves() <= RowIndex.MOST_MOVES);
                    }
                    assertEquals(model.size(), index.size());
                    if (i % 50 == 0) {
                        for (int r = 1; r <= rows; r++) {
                            assertEquals("row " + r + " mask " + mask + " op " + i, model.containsKey(r) ? r : 0,
                                    index.find((r * 0x9E3779B9) & mask, r, 0L, 0L));
                        }
                    }
                }
            }
        }
    }

    /** Equal hashes, the oldest row out for every new one: the lines the old rows leave are used again. */
    @Test
    public void churnInOneBucketKeepsItsLines() {
        final RowIndex index = index(RowIndex.STEP);
        for (int row = 1; row <= 200_000; row++) {
            index.insert(row, 5);
            if (row > 40) {
                index.remove(row - 40, 5);
            }
        }
        assertEquals(40, index.size());
        assertTrue("spill lines ever used: " + index.spillLines(), index.spillLines() <= 40);
        for (int row = 1; row <= 200_000; row++) {
            assertEquals(row > 200_000 - 40 ? row : 0, index.find(5, row, 0L, 0L));
        }
    }

    private static int mostMoves(final int step, final int rows, final int hashFactor) {
        final RowIndex index = index(step);
        int most = 0;
        for (int row = 1; row <= rows; row++) {
            index.insert(row, row * hashFactor);
            most = Math.max(most, index.lastMoves());
        }
        return most;
    }

    @Test
    public void oneInsertMovesAtMostTheStepWhateverTheHashes() {
        assertTrue(mostMoves(RowIndex.STEP, 1_000_000, 0x9E3779B9) <= RowIndex.MOST_MOVES);
        assertTrue("equal hashes", mostMoves(RowIndex.STEP, 20_000, 0) <= RowIndex.MOST_MOVES);
    }

    @Test
    public void controlWithoutTheStepOneInsertMovesTheTable() {
        assertTrue(mostMoves(Integer.MAX_VALUE, 1_000_000, 0x9E3779B9) > 200_000);
        assertTrue("equal hashes", mostMoves(Integer.MAX_VALUE, 20_000, 0) > 10_000);
    }

    @Test
    public void theHashIsSipHash13() {
        // SipHash-1-3 rounds written out word by word, against the folded loop
        final long k0 = 0x0706050403020100L;
        final long k1 = 0x0f0e0d0c0b0a0908L;
        final long[] message = {0x1122334455667788L, -1L, 42L};
        final long[] v = {k0 ^ 0x736f6d6570736575L, k1 ^ 0x646f72616e646f6dL, k0 ^ 0x6c7967656e657261L, k1 ^ 0x7465646279746573L};
        for (final long m : message) {
            v[3] ^= m;
            round(v);
            v[0] ^= m;
        }
        v[2] ^= 0xff;
        round(v);
        round(v);
        round(v);
        final long h = v[0] ^ v[1] ^ v[2] ^ v[3];
        assertEquals((int) (h ^ (h >>> 32)), new KeyHash(k0, k1).hash(message[0], message[1], message[2]));
    }

    private static void round(final long[] v) {
        v[0] += v[1];
        v[1] = Long.rotateLeft(v[1], 13);
        v[1] ^= v[0];
        v[0] = Long.rotateLeft(v[0], 32);
        v[2] += v[3];
        v[3] = Long.rotateLeft(v[3], 16);
        v[3] ^= v[2];
        v[0] += v[3];
        v[3] = Long.rotateLeft(v[3], 21);
        v[3] ^= v[0];
        v[2] += v[1];
        v[1] = Long.rotateLeft(v[1], 17);
        v[1] ^= v[2];
        v[2] = Long.rotateLeft(v[2], 32);
    }
}
