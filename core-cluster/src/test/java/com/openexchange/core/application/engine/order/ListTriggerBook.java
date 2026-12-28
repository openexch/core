// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import org.agrona.collections.LongArrayList;

import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/** The trigger book as it was: a list per stop price and one of the trailing orders. The reference of {@link TriggerBookTest}. */
final class ListTriggerBook {

    private static final int MARKETS = CoreConfigStateMachine.MAX_MARKETS + 1;

    private final TreeMap<Long, LongArrayList>[] sellStops;
    private final TreeMap<Long, LongArrayList>[] buyStops;
    private final LongArrayList[] trailing;
    private final int[] stopCount = new int[MARKETS];

    @SuppressWarnings("unchecked")
    ListTriggerBook() {
        sellStops = new TreeMap[MARKETS];
        buyStops = new TreeMap[MARKETS];
        trailing = new LongArrayList[MARKETS];
        for (int m = 0; m < MARKETS; m++) {
            sellStops[m] = new TreeMap<>();
            buyStops[m] = new TreeMap<>();
            trailing[m] = new LongArrayList();
        }
    }

    void add(final CoreOrder o) {
        if (o.orderType == OrderEngine.TYPE_TRAILING_STOP) {
            insertSorted(trailing[o.marketId], o.orderId);
            return;
        }
        final TreeMap<Long, LongArrayList> book = o.side == OrderEngine.SIDE_SELL ? sellStops[o.marketId] : buyStops[o.marketId];
        insertSorted(book.computeIfAbsent(o.stopPrice, k -> new LongArrayList()), o.orderId);
        stopCount[o.marketId]++;
    }

    void remove(final CoreOrder o) {
        if (o.orderType == OrderEngine.TYPE_TRAILING_STOP) {
            removeValue(trailing[o.marketId], o.orderId);
            return;
        }
        final TreeMap<Long, LongArrayList> book = o.side == OrderEngine.SIDE_SELL ? sellStops[o.marketId] : buyStops[o.marketId];
        final LongArrayList ids = book.get(o.stopPrice);
        if (ids != null && removeValue(ids, o.orderId)) {
            stopCount[o.marketId]--;
            if (ids.isEmpty()) {
                book.remove(o.stopPrice);
            }
        }
    }

    /**
     * Collect the stop orders this quote fires into {@code out} (unsorted): SELL stops with {@code stopPrice >= bestBid}
     * (bid at or below the stop), BUY stops with {@code stopPrice <= bestAsk}. A side at 0 has no quote and fires nothing.
     */
    void collectFiredStops(final int marketId, final long bestBid, final long bestAsk, final LongArrayList out) {
        if (bestBid > 0) {
            for (final Map.Entry<Long, LongArrayList> e : sellStops[marketId].tailMap(bestBid, true).entrySet()) {
                appendAll(e.getValue(), out);
            }
        }
        if (bestAsk > 0) {
            final NavigableMap<Long, LongArrayList> fired = buyStops[marketId].headMap(bestAsk, true);
            for (final Map.Entry<Long, LongArrayList> e : fired.entrySet()) {
                appendAll(e.getValue(), out);
            }
        }
    }

    /** Every armed order of a market into {@code out}, unsorted. */
    void collectAll(final int marketId, final LongArrayList out) {
        for (final LongArrayList ids : sellStops[marketId].values()) {
            appendAll(ids, out);
        }
        for (final LongArrayList ids : buyStops[marketId].values()) {
            appendAll(ids, out);
        }
        appendAll(trailing[marketId], out);
    }

    /** The trailing orders of a market, ascending by id (the caller mutates arms in this order). */
    LongArrayList trailing(final int marketId) {
        return trailing[marketId];
    }

    int stopCount(final int marketId) {
        return stopCount[marketId];
    }

    int trailingCount(final int marketId) {
        return trailing[marketId].size();
    }

    private static void appendAll(final LongArrayList from, final LongArrayList out) {
        for (int i = 0; i < from.size(); i++) {
            out.addLong(from.getLong(i));
        }
    }

    private static void insertSorted(final LongArrayList list, final long value) {
        int lo = 0;
        int hi = list.size();
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (list.getLong(mid) < value) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo < list.size() && list.getLong(lo) == value) {
            return;
        }
        list.addLong(lo, value);
    }

    private static boolean removeValue(final LongArrayList list, final long value) {
        for (int i = 0; i < list.size(); i++) {
            if (list.getLong(i) == value) {
                list.removeAt(i);
                return true;
            }
        }
        return false;
    }
}
