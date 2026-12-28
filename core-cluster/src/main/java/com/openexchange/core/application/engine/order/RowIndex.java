// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

/**
 * A hash index over the int rows of a table, which never rehashes as a whole. A bucket is eight longs side by side: seven
 * slots {@code (hash, row)} and a link to a spill line of the same shape. A lookup reads one bucket, and reads a row only
 * when all 32 hash bits agree, so a miss touches no row.
 *
 * <p>When the rows outnumber {@link #LOAD} per bucket the index sets out to double its buckets (linear hashing), and every
 * insert does {@link #STEP} unit of it: it splits one bucket, or puts back one spill line of a bucket under split. A unit
 * moves at most {@link #SLOTS} rows. The spill lines of a bucket under split wait on a pending chain, which lookups read
 * too, so even one endless chain is moved a line at a time.</p>
 *
 * <p>The bound is on rows MOVED. A lookup among many equal hashes walks them all; the owner's hash has to prevent that
 * ({@link KeyHash}). An index holds a key once; the owner looks before it inserts. The index never shrinks. Service
 * thread only.</p>
 */
abstract class RowIndex {

    /** One bucket split per insert is five times what keeps up with the growth. */
    static final int STEP = 1;
    static final int SLOTS = 7;
    /** The most rows one insert moves. */
    static final int MOST_MOVES = STEP * SLOTS;
    private static final int NEXT = SLOTS;
    private static final int NOT_FOUND = -1;
    private static final int LINE_BITS = 3;
    private static final int LOAD = 5;
    private static final int FIRST_BUCKETS = 16;
    private static final int MAX_BUCKETS = 1 << 27;

    private final int step;
    private final LongPages buckets = new LongPages();
    private final Rows spill = new Rows(LINE_BITS);
    private int size;
    /** Buckets are {@code base + split}: those below {@code split} and their twins use one more hash bit than the rest. */
    private int base = FIRST_BUCKETS;
    private int split;
    /** The number of buckets the index is growing to; equal to the number it has when it is not growing. */
    private int goal = FIRST_BUCKETS;
    /** Spill lines of the bucket split last that are not put back yet, and the hash bits their rows share. */
    private int pending;
    private int pendingBucket;
    private int pendingMask;
    private int lastMoves;

    /** @param step units of growth per insert; {@code Integer.MAX_VALUE} rehashes the table at once (a test's control). */
    RowIndex(final int step) {
        this.step = step;
        for (int b = 0; b < FIRST_BUCKETS; b++) {
            buckets.set((long) b << LINE_BITS, 0L);
        }
    }

    /** Whether {@code row} holds the key {@code (a, b, c)}; called only for a row whose hash is the key's. */
    abstract boolean matches(int row, long a, long b, long c);

    final int size() {
        return size;
    }

    /** Rows moved to another place by the last insert (test hook). */
    final int lastMoves() {
        return lastMoves;
    }

    /** The most spill lines the index ever held (test hook). */
    final int spillLines() {
        return spill.last();
    }

    /** The row of the key, or 0. */
    final int find(final int hash, final long a, final long b, final long c) {
        final long at = (long) bucket(hash) << LINE_BITS;
        final long[] page = buckets.page(at);
        final int line = LongPages.offset(at);
        for (int i = line; i < line + SLOTS; i++) {
            final long slot = page[i];
            if ((int) (slot >>> 32) == hash && (int) slot != 0 && matches((int) slot, a, b, c)) {
                return (int) slot;
            }
        }
        final int next = (int) page[line + NEXT];
        final int row = next == 0 ? 0 : findSpilled(next, hash, a, b, c);
        return row != 0 || !pendingHolds(hash) ? row : findSpilled(pending, hash, a, b, c);
    }

    private int findSpilled(final int first, final int hash, final long a, final long b, final long c) {
        for (int line = first; line != 0; line = (int) spill.get(line, NEXT)) {
            for (int i = 0; i < SLOTS; i++) {
                final long slot = spill.get(line, i);
                if ((int) (slot >>> 32) == hash && (int) slot != 0 && matches((int) slot, a, b, c)) {
                    return (int) slot;
                }
            }
        }
        return 0;
    }

    /** Add a row whose key the index does not hold. */
    final void insert(final int row, final int hash) {
        put(((long) hash << 32) | row);
        size++;
        grow();
    }

    /** Take {@code row}, inserted under {@code hash}, out; it must be in the index. */
    final void remove(final int row, final int hash) {
        final long wanted = ((long) hash << 32) | row;
        final long at = (long) bucket(hash) << LINE_BITS;
        final long[] page = buckets.page(at);
        final int line = LongPages.offset(at);
        for (int i = line; i < line + SLOTS; i++) {
            if (page[i] == wanted) {
                page[i] = 0L;
                size--;
                return;
            }
        }
        final int first = (int) page[line + NEXT];
        int left = removeSpilled(first, wanted);
        if (left != NOT_FOUND) {
            page[line + NEXT] = left;
        } else {
            left = pendingHolds(hash) ? removeSpilled(pending, wanted) : NOT_FOUND;
            if (left == NOT_FOUND) {
                throw new IllegalStateException("row " + row + " is not in its index");
            }
            pending = left;
        }
        size--;
    }

    /** Clear the slot in the chain that starts at {@code first} and free its line when that was the last one; the chain's first line then. */
    private int removeSpilled(final int first, final long wanted) {
        int previous = 0;
        for (int line = first; line != 0; line = (int) spill.get(line, NEXT)) {
            for (int i = 0; i < SLOTS; i++) {
                if (spill.get(line, i) == wanted) {
                    spill.set(line, i, 0L);
                    if (!isEmpty(line)) {
                        return first;
                    }
                    final long next = spill.get(line, NEXT);
                    spill.free(line);
                    if (previous == 0) {
                        return (int) next;
                    }
                    spill.set(previous, NEXT, next);
                    return first;
                }
            }
            previous = line;
        }
        return NOT_FOUND;
    }

    private boolean isEmpty(final int line) {
        for (int i = 0; i < SLOTS; i++) {
            if (spill.get(line, i) != 0L) {
                return false;
            }
        }
        return true;
    }

    /** Into the first free slot of the bucket, else of its first spill line, else of a new one in front. */
    private void put(final long slot) {
        final long at = (long) bucket((int) (slot >>> 32)) << LINE_BITS;
        final long[] page = buckets.page(at);
        final int line = LongPages.offset(at);
        for (int i = line; i < line + SLOTS; i++) {
            if (page[i] == 0L) {
                page[i] = slot;
                return;
            }
        }
        final int first = (int) page[line + NEXT];
        if (first != 0) {
            for (int i = 0; i < SLOTS; i++) {
                if (spill.get(first, i) == 0L) {
                    spill.set(first, i, slot);
                    return;
                }
            }
        }
        final int added = spill.alloc();
        spill.set(added, 0, slot);
        for (int i = 1; i < SLOTS; i++) {
            spill.set(added, i, 0L);
        }
        spill.set(added, NEXT, first);
        page[line + NEXT] = added;
    }

    private int bucket(final int hash) {
        final int b = hash & (base - 1);
        return b < split ? hash & (2 * base - 1) : b;
    }

    private boolean pendingHolds(final int hash) {
        return pending != 0 && (hash & pendingMask) == pendingBucket;
    }

    private void grow() {
        lastMoves = 0;
        if (base + split == goal && size > LOAD * (long) goal && goal < MAX_BUCKETS) {
            goal <<= 1;
        }
        for (int units = step; units > 0; units--) {
            if (pending != 0) {
                final int line = pending;
                pending = (int) spill.get(line, NEXT);
                for (int i = 0; i < SLOTS; i++) {
                    final long slot = spill.get(line, i);
                    if (slot != 0L) {
                        put(slot);
                        lastMoves++;
                    }
                }
                spill.free(line);
            } else if (base + split < goal) {
                splitBucket();
            } else {
                return;
            }
        }
    }

    /** Give the next bucket its twin and move the rows whose next hash bit is set; its spill lines become the pending chain. */
    private void splitBucket() {
        final long from = (long) split << LINE_BITS;
        final long to = (long) (base + split) << LINE_BITS;
        buckets.set(to, 0L); // makes the page; a bucket never used is all zeros
        final long[] source = buckets.page(from);
        final long[] target = buckets.page(to);
        final int s = LongPages.offset(from);
        final int t = LongPages.offset(to);
        int moved = 0;
        for (int i = 0; i < SLOTS; i++) {
            final long slot = source[s + i];
            if (slot != 0L && ((int) (slot >>> 32) & base) != 0) {
                target[t + moved++] = slot;
                source[s + i] = 0L;
            }
        }
        lastMoves += moved;
        pending = (int) source[s + NEXT];
        source[s + NEXT] = 0L;
        pendingBucket = split;
        pendingMask = base - 1;
        if (++split == base) {
            base <<= 1;
            split = 0;
        }
    }
}
