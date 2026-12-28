// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.application.engine.time.EntryTree;
import org.agrona.collections.LongArrayList;

/**
 * The armed synthetic orders per market. Derived state: an order is here iff its record is
 * PENDING_TRIGGER and not quarantined (or its quarantine exit waits for the end of a start check), the book is rebuilt from the records at restore and never serialized. Stops are
 * sorted by (stop price, orderId) per side, trailing orders by orderId. The firing order is decided by the caller
 * (ascending order id across sides and types), so the internal order only has to be a function of the records.
 *
 * <p>Many orders share a round price, and one tick, sweep or lift can take all of them out. An add or remove therefore costs
 * the logarithm of the number of orders, whatever their prices are, and allocates nothing once the book has been as large
 * before.</p>
 */
final class TriggerBook {

    private static final int MARKETS = CoreConfigStateMachine.MAX_MARKETS + 1;

    // one tree per market, made with its first order
    private final EntryTree[] sellStops = new EntryTree[MARKETS];
    private final EntryTree[] buyStops = new EntryTree[MARKETS];
    private final EntryTree[] trailing = new EntryTree[MARKETS];
    private int lastMoves;

    void add(final CoreOrder o) {
        final EntryTree[] trees = treesOf(o);
        if (trees[o.marketId] == null) {
            trees[o.marketId] = new EntryTree();
        }
        trees[o.marketId].add(keyOf(o), o.orderId, 0);
        lastMoves = trees[o.marketId].lastMoves();
    }

    void remove(final CoreOrder o) {
        final EntryTree tree = treesOf(o)[o.marketId];
        if (tree != null) {
            tree.remove(keyOf(o), o.orderId, 0);
            lastMoves = tree.lastMoves();
        }
    }

    private EntryTree[] treesOf(final CoreOrder o) {
        return o.orderType == OrderEngine.TYPE_TRAILING_STOP ? trailing : o.side == OrderEngine.SIDE_SELL ? sellStops : buyStops;
    }

    private static long keyOf(final CoreOrder o) {
        return o.orderType == OrderEngine.TYPE_TRAILING_STOP ? 0L : o.stopPrice;
    }

    /**
     * Collect the stop orders this quote fires into {@code out} (unsorted): SELL stops with {@code stopPrice >= bestBid}
     * (bid at or below the stop), BUY stops with {@code stopPrice <= bestAsk}. A side at 0 has no quote and fires nothing.
     */
    void collectFiredStops(final int marketId, final long bestBid, final long bestAsk, final LongArrayList out) {
        if (bestBid > 0) {
            collect(sellStops[marketId], bestBid, Long.MAX_VALUE, out);
        }
        if (bestAsk > 0) {
            collect(buyStops[marketId], Long.MIN_VALUE, bestAsk, out);
        }
    }

    /** Every armed order of a market into {@code out}, unsorted. */
    void collectAll(final int marketId, final LongArrayList out) {
        collect(sellStops[marketId], Long.MIN_VALUE, Long.MAX_VALUE, out);
        collect(buyStops[marketId], Long.MIN_VALUE, Long.MAX_VALUE, out);
        collectTrailing(marketId, out);
    }

    /** The trailing orders of a market into {@code out}, ascending by id (the caller mutates arms in this order). */
    void collectTrailing(final int marketId, final LongArrayList out) {
        collect(trailing[marketId], 0L, 0L, out);
    }

    private static void collect(final EntryTree tree, final long from, final long to, final LongArrayList out) {
        if (tree != null) {
            tree.idsBetween(from, to, out);
        }
    }

    int stopCount(final int marketId) {
        return size(sellStops[marketId]) + size(buyStops[marketId]);
    }

    int trailingCount(final int marketId) {
        return size(trailing[marketId]);
    }

    private static int size(final EntryTree tree) {
        return tree == null ? 0 : tree.size();
    }

    /** Entries the last add or remove moved (test hook). */
    int lastMoves() {
        return lastMoves;
    }
}
