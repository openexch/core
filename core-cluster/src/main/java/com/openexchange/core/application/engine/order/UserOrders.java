// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.time.EntryTree;

import java.util.function.LongToIntFunction;

/**
 * The live orders of each user as a list ascending by orderId, with the user's open count. The core hands orderIds out in
 * ascending order, so an order is linked in at the end. Every {@link #GAP}th order of a list is also in a sorted tree,
 * which is how a page finds the place to start at: from there it follows the links, at most {@link #GAP} orders back to the
 * first one wanted and then one per order of the page.
 *
 * <p>An order that is not the highest of its list (a broken image) is walked to its place from the end. Service thread
 * only.</p>
 */
final class UserOrders {

    static final int GAP = 64;

    // an order's columns; LINKS is the pair (previous, next) of order rows
    private static final int ORDER = 0;
    private static final int LINKS = 1;
    /** Bits 32-63: the row of the user's list. Bit 0: this order is in the tree. */
    private static final int LIST = 2;

    // a list's columns; ENDS is (first, last) order row, SINCE counts the orders linked in since the last one in the tree
    private static final int USER = 0;
    private static final int COUNT = 1;
    private static final int ENDS = 2;
    private static final int SINCE = 3;

    private final int gap;
    private final KeyHash hash;
    private final LongToIntFunction rowOf;
    private final Rows orders = new Rows(2);
    private final Rows lists = new Rows(2);
    private final RowIndex byUser;
    private final EntryTree marked = new EntryTree();
    private int lastWalk;

    /**
     * @param gap   {@link #GAP}; an endless one leaves the tree empty (a test's control)
     * @param rowOf the row {@link #add} gave the live order with this id
     */
    UserOrders(final int step, final KeyHash hash, final int gap, final LongToIntFunction rowOf) {
        this.gap = gap;
        this.hash = hash;
        this.rowOf = rowOf;
        byUser = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return lists.get(row, USER) == a;
            }
        };
    }

    /** @return the row the order has until it is removed */
    int add(final long orderId, final long userId) {
        final int order = orders.alloc();
        orders.set(order, ORDER, orderId);
        join(order, orderId, userId);
        return order;
    }

    /** Replace the order's user (a broken image names an orderId twice); the old user's count stays as it is. */
    void changeUser(final int order, final long userId) {
        final int old = list(order);
        if (lists.get(old, USER) != userId) {
            unlink(old, order);
            join(order, orders.get(order, ORDER), userId);
        }
    }

    private void join(final int order, final long orderId, final long userId) {
        final int h = hash.hash(userId);
        int list = byUser.find(h, userId, 0L, 0L);
        if (list == 0) {
            list = lists.alloc();
            lists.set(list, USER, userId);
            lists.set(list, COUNT, 0L);
            lists.set(list, ENDS, 0L);
            lists.set(list, SINCE, 0L);
            byUser.insert(list, h);
        }
        lists.set(list, COUNT, lists.get(list, COUNT) + 1);
        final long ends = lists.get(list, ENDS);
        int previous = last(ends);
        int next = 0;
        while (previous != 0 && orderId(previous) > orderId) {
            next = previous;
            previous = first(orders.get(previous, LINKS));
        }
        orders.set(order, LINKS, pair(previous, next));
        connect(list, previous, next, order, order);
        final long since = lists.get(list, SINCE) + 1;
        if (since == gap) {
            marked.add(userId, orderId, 0);
        }
        orders.set(order, LIST, (long) list << 32 | (since == gap ? 1 : 0));
        lists.set(list, SINCE, since == gap ? 0L : since);
    }

    void remove(final int order) {
        final int list = list(order);
        unlink(list, order);
        final long left = lists.get(list, COUNT) - 1;
        lists.set(list, COUNT, left);
        if (left == 0) {
            byUser.remove(list, hash.hash(lists.get(list, USER)));
            lists.free(list);
        }
        orders.free(order);
    }

    /** Take the order out of its list. One in the tree hands its place there to the order before it, so no gap grows. */
    private void unlink(final int list, final int order) {
        final long around = orders.get(order, LINKS);
        final int previous = first(around);
        connect(list, previous, last(around), last(around), previous);
        if (isMarked(order)) {
            final long userId = lists.get(list, USER);
            marked.remove(userId, orderId(order), 0);
            if (previous != 0 && !isMarked(previous)) {
                marked.add(userId, orderId(previous), 0);
                orders.set(previous, LIST, orders.get(previous, LIST) | 1);
            }
        }
    }

    /** Point what is around a place of the list, two orders or its ends, at the given rows. */
    private void connect(final int list, final int previous, final int next, final int nextOfPrevious,
                         final int previousOfNext) {
        if (previous != 0) {
            orders.set(previous, LINKS, pair(first(orders.get(previous, LINKS)), nextOfPrevious));
        }
        if (next != 0) {
            orders.set(next, LINKS, pair(previousOfNext, last(orders.get(next, LINKS))));
        }
        if (previous == 0 || next == 0) {
            final long ends = lists.get(list, ENDS);
            lists.set(list, ENDS, pair(previous == 0 ? nextOfPrevious : first(ends), next == 0 ? previousOfNext : last(ends)));
        }
    }

    long orderId(final int order) {
        return orders.get(order, ORDER);
    }

    /** The highest order row ever handed out. */
    int last() {
        return orders.last();
    }

    int openCount(final long userId) {
        final int list = byUser.find(hash.hash(userId), userId, 0L, 0L);
        return list == 0 ? 0 : (int) lists.get(list, COUNT);
    }

    /** The row of the user's first live order above {@code orderId}; 0 = none. */
    int firstAbove(final long userId, final long orderId) {
        final int list = byUser.find(hash.hash(userId), userId, 0L, 0L);
        if (list == 0) {
            return 0;
        }
        // the first order of the tree above it, or the end of the list; then back to the first one above it
        final long from = marked.idAbove(userId, orderId, orderId);
        int order = from == orderId ? last(lists.get(list, ENDS)) : rowOf.applyAsInt(from);
        int first = 0;
        lastWalk = 0;
        while (order != 0 && orderId(order) > orderId) {
            first = order;
            lastWalk++;
            order = first(orders.get(order, LINKS));
        }
        return first;
    }

    /** The order behind this one in its user's list; 0 = none. */
    int next(final int order) {
        return last(orders.get(order, LINKS));
    }

    private int list(final int order) {
        return (int) (orders.get(order, LIST) >>> 32);
    }

    private boolean isMarked(final int order) {
        return (orders.get(order, LIST) & 1) != 0;
    }

    private static long pair(final int first, final int last) {
        return (long) first << 32 | last;
    }

    private static int first(final long pair) {
        return (int) (pair >>> 32);
    }

    private static int last(final long pair) {
        return (int) pair;
    }

    /** Users the last add moved in the index (test hook). */
    int lastMoves() {
        return byUser.lastMoves();
    }

    /** Orders the last {@link #firstAbove} walked over (test hook). */
    int lastWalk() {
        return lastWalk;
    }
}
