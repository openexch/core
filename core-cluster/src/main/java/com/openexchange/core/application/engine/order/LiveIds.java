// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.time.EntryTree;

/**
 * The ids of all live orders as one bit each, in blocks of {@link #IDS} ids; a block exists while an order in it lives. A
 * sorted tree holds the block numbers. The core hands orderIds out in ascending order, so nearly every order only sets a bit
 * in the newest block and later clears it, and one in {@link #IDS} touches the tree. Service thread only.
 */
final class LiveIds {

    private static final int WORDS = 14;
    /** Ids of one block. */
    static final int IDS = WORDS * Long.SIZE;

    // a block's columns: its number, its live ids, then the bits
    private static final int NUMBER = 0;
    private static final int COUNT = 1;
    private static final int BITS = 2;

    private final KeyHash hash;
    private final Rows blocks = new Rows(4);
    private final RowIndex byNumber;
    private final EntryTree numbers = new EntryTree();
    private int lastVisited;

    LiveIds(final int step, final KeyHash hash) {
        this.hash = hash;
        byNumber = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return blocks.get(row, NUMBER) == a;
            }
        };
    }

    private int find(final long number) {
        return byNumber.find(hash.hash(number), number, 0L, 0L);
    }

    /** An id that is not in it. */
    void add(final long id) {
        final long number = Math.floorDiv(id, (long) IDS);
        int block = find(number);
        if (block == 0) {
            block = blocks.alloc();
            blocks.set(block, NUMBER, number);
            for (int column = COUNT; column < BITS + WORDS; column++) {
                blocks.set(block, column, 0L);
            }
            byNumber.insert(block, hash.hash(number));
            numbers.add(0L, number, 0);
        }
        blocks.set(block, COUNT, blocks.get(block, COUNT) + 1);
        final int at = Math.floorMod(id, IDS);
        blocks.set(block, BITS + at / Long.SIZE, blocks.get(block, BITS + at / Long.SIZE) | 1L << at);
    }

    /** An id that is in it. */
    void remove(final long id) {
        final long number = Math.floorDiv(id, (long) IDS);
        final int block = find(number);
        final int at = Math.floorMod(id, IDS);
        blocks.set(block, BITS + at / Long.SIZE, blocks.get(block, BITS + at / Long.SIZE) & ~(1L << at));
        final long left = blocks.get(block, COUNT) - 1;
        blocks.set(block, COUNT, left);
        if (left == 0) {
            byNumber.remove(block, hash.hash(number));
            blocks.free(block);
            numbers.remove(0L, number, 0);
        }
    }

    /**
     * Fill {@code ids} with the lowest live ids above {@code after}, ascending. Every block but the first holds a live id
     * above it, so this visits at most one block more than {@code ids} takes.
     *
     * @return how many
     */
    int above(final long after, final long[] ids) {
        if (after == Long.MAX_VALUE) {
            return 0;
        }
        int n = 0;
        lastVisited = 0;
        long number = Math.floorDiv(after + 1, (long) IDS);
        int from = Math.floorMod(after + 1, IDS);
        while (true) {
            final int block = find(number);
            lastVisited++;
            for (int word = from / Long.SIZE; block != 0 && word < WORDS; word++) {
                long bits = blocks.get(block, BITS + word);
                if (word == from / Long.SIZE) {
                    bits &= -1L << from;
                }
                for (; bits != 0; bits &= bits - 1) {
                    if (n == ids.length) {
                        return n;
                    }
                    ids[n++] = number * IDS + word * Long.SIZE + Long.numberOfTrailingZeros(bits);
                }
            }
            final long next = n == ids.length ? number : numbers.idAbove(0L, number, number);
            if (next == number) {
                return n;
            }
            number = next;
            from = 0;
        }
    }

    /** Blocks the last {@link #above} visited (test hook). */
    int lastVisited() {
        return lastVisited;
    }

    /** Blocks the last add moved in the index (test hook). */
    int lastMoves() {
        return byNumber.lastMoves();
    }
}
