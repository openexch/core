// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.junit.Test;

import java.util.Random;
import java.util.TreeSet;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** The bitmap of live order ids against a sorted set, and the most one page reads. */
public class LiveIdsTest {

    private static final KeyHash HASH = new KeyHash(5, 7);

    @Test
    public void everyPageIsThatOfASortedSet() {
        for (long seed = 1; seed <= 6; seed++) {
            final Random random = new Random(seed);
            final TreeSet<Long> want = new TreeSet<>();
            final LiveIds ids = new LiveIds(RowIndex.STEP, HASH);
            final int span = seed % 2 == 0 ? 2_000 : 400_000; // full blocks, and blocks with hardly an id
            for (int i = 0; i < 60_000; i++) {
                final long id = random.nextInt(200) == 0 ? Long.MAX_VALUE - random.nextInt(3) : random.nextInt(span) - 5L;
                if (want.remove(id)) {
                    ids.remove(id);
                } else {
                    want.add(id);
                    ids.add(id);
                }
                if (i % 20 == 0) {
                    final long after = random.nextInt(50) == 0 ? Long.MAX_VALUE - random.nextInt(4)
                            : random.nextInt(50) == 0 ? Long.MIN_VALUE : random.nextInt(span) - 6L;
                    final long[] page = new long[1 + random.nextInt(100)];
                    final long[] expected = want.tailSet(after, false).stream().limit(page.length).mapToLong(Long::longValue)
                            .toArray();
                    final int n = ids.above(after, page);
                    assertArrayEquals(expected, java.util.Arrays.copyOf(page, n));
                    assertTrue(after == Long.MAX_VALUE || ids.lastVisited() <= page.length + 1);
                }
            }
        }
    }

    /** The longest page: every order of it alone in its block, the first block without one above the cursor. */
    @Test
    public void aPageVisitsAtMostOneBlockPerIdAndOneMore() {
        final LiveIds ids = new LiveIds(RowIndex.STEP, HASH);
        for (int i = 0; i < 100_000; i++) {
            ids.add((long) i * LiveIds.IDS);
        }
        final long[] page = new long[OrderEngine.ORDER_SNAPSHOT_PAGE + 1];
        assertEquals(page.length, ids.above(0L, page));
        assertEquals(page.length + 1, ids.lastVisited());
        assertEquals(page.length, ids.above(-1L, page));
        assertEquals("the block of the cursor holds the first one here", page.length, ids.lastVisited());
    }
}
