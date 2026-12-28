// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

/**
 * Rows of {@code 2^widthBits} longs on {@link LongPages}, named by an int from 1 up (0 is "no row"). A freed row is the
 * next one handed out; rows are reused, pages are never given back. A row handed out holds whatever its last user left,
 * so its owner writes every column. Service thread only.
 */
final class Rows {

    static final int MAX_ROW = (1 << 28) - 1;

    private final LongPages pages = new LongPages();
    private final int widthBits;
    /** The free list, through column 0. */
    private int free;
    private int last;

    Rows(final int widthBits) {
        this.widthBits = widthBits;
    }

    int alloc() {
        if (free != 0) {
            final int row = free;
            free = (int) get(row, 0);
            return row;
        }
        if (last == MAX_ROW) {
            throw new IllegalStateException("more than " + MAX_ROW + " rows");
        }
        return ++last;
    }

    void free(final int row) {
        set(row, 0, free);
        free = row;
    }

    /** The highest row ever handed out: a full scan visits 1 to this. */
    int last() {
        return last;
    }

    long get(final int row, final int column) {
        return pages.get(((long) row << widthBits) + column);
    }

    void set(final int row, final int column, final long v) {
        pages.set(((long) row << widthBits) + column, v);
    }
}
