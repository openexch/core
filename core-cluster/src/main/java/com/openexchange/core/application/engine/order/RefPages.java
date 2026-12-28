// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

/** {@link LongPages} for references: pages of 1024, indexes below 2^30. An index never written reads as null. */
final class RefPages<T> {

    private static final int BITS = 10;
    private static final int MASK = (1 << BITS) - 1;

    private final Object[][][] root = new Object[1 << BITS][][];

    @SuppressWarnings("unchecked")
    T get(final int i) {
        final Object[][] dir = root[i >>> (2 * BITS)];
        final Object[] page = dir == null ? null : dir[(i >>> BITS) & MASK];
        return page == null ? null : (T) page[i & MASK];
    }

    void set(final int i, final T v) {
        final int r = i >>> (2 * BITS);
        Object[][] dir = root[r];
        if (dir == null) {
            dir = root[r] = new Object[1 << BITS][];
        }
        final int d = (i >>> BITS) & MASK;
        Object[] page = dir[d];
        if (page == null) {
            page = dir[d] = new Object[1 << BITS];
        }
        page[i & MASK] = v;
    }
}
