// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

/**
 * A long array that grows by one 8 KB page at a time and never copies what it holds: root, directory and page are all of
 * a fixed size, so the most one write can allocate is one directory and one page. A new page reads as zeros. A page is
 * read only after something was written to it. Indexes below 2^31. Service thread only.
 */
final class LongPages {

    private static final int PAGE_BITS = 10;
    private static final int DIR_BITS = 12;
    private static final int ROOT_BITS = 9;
    private static final int PAGE_MASK = (1 << PAGE_BITS) - 1;
    private static final int DIR_MASK = (1 << DIR_BITS) - 1;

    private final long[][][] root = new long[1 << ROOT_BITS][][];

    long get(final long i) {
        return root[(int) (i >>> (PAGE_BITS + DIR_BITS))][(int) (i >>> PAGE_BITS) & DIR_MASK][(int) i & PAGE_MASK];
    }

    /** The page that holds index {@code i}, written before; {@link #offset} is the place of {@code i} in it. */
    long[] page(final long i) {
        return root[(int) (i >>> (PAGE_BITS + DIR_BITS))][(int) (i >>> PAGE_BITS) & DIR_MASK];
    }

    static int offset(final long i) {
        return (int) i & PAGE_MASK;
    }

    void set(final long i, final long v) {
        final int r = (int) (i >>> (PAGE_BITS + DIR_BITS));
        long[][] dir = root[r];
        if (dir == null) {
            dir = root[r] = new long[1 << DIR_BITS][];
        }
        final int d = (int) (i >>> PAGE_BITS) & DIR_MASK;
        long[] page = dir[d];
        if (page == null) {
            page = dir[d] = new long[1 << PAGE_BITS];
        }
        page[(int) i & PAGE_MASK] = v;
    }
}
