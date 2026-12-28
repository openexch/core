// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.domain.CoreOrderView;

import java.util.Arrays;
import java.util.function.Consumer;

/**
 * The live order records and their DERIVED indexes: per-user open count (the one slot definition, lifecycle
 * B9#4) and the (userId, clientOrderId) index of ACTIVE orders. That index holds every live record's clientOrderId and,
 * while a replace that names a new one is open, that new one too ({@link CoreOrder#pendingClientOrderIdHigh}): the id
 * is reserved for the order until the window resolves or aborts. Only the records are serialized (layout
 * section 2, ascending orderId); every index is rebuilt from them on restore, so the bytes are a function
 * of state. Service-thread only; pooled records; sorted scratch for canonical traversal. Every index and the pool grow a
 * page or a few moved rows at a time ({@link RowIndex}), so no command pays for the number of live orders.
 */
public final class OrderStore {

    /** The rows of the clientOrderId index: (userId, high, low) and the order that holds the id. */
    private static final int USER = 0;
    private static final int HIGH = 1;
    private static final int LOW = 2;
    private static final int ORDER = 3;

    private final int step;
    private final KeyHash hash;
    /** Row numbers of the live records; the record of a row is {@code records.get(row)}, null on a free one. */
    private UserOrders live;
    private LiveIds ids;
    private RefPages<CoreOrder> records;
    private RowIndex byId;
    private Rows clientIds;
    private RowIndex byClientId;
    /** Recycled records, the last one back is the first one out. */
    private final RefPages<CoreOrder> pool = new RefPages<>();
    private int pooled;
    private long[] scratch = new long[256];
    private long[] page = new long[0];

    public OrderStore() {
        this(RowIndex.STEP, KeyHash.PROCESS);
    }

    /** Tests choose the growth step (the bound's negative control) and the hash secret. */
    OrderStore(final int step, final KeyHash hash) {
        this.step = step;
        this.hash = hash;
        clear();
    }

    public CoreOrder acquire() {
        if (pooled == 0) {
            return new CoreOrder();
        }
        final CoreOrder o = pool.get(--pooled);
        pool.set(pooled, null);
        return o;
    }

    /** Insert a live record and index it. */
    public void add(final CoreOrder o) {
        final int h = hash.hash(o.orderId);
        int row = byId.find(h, o.orderId, 0L, 0L);
        if (row == 0) {
            row = live.add(o.orderId, o.userId);
            byId.insert(row, h);
            ids.add(o.orderId);
        } else {
            live.changeUser(row, o.userId);
        }
        records.set(row, o);
        if (o.hasClientOrderId()) {
            index(o, o.clientOrderIdHigh, o.clientOrderIdLow);
        }
        if (o.hasPendingClientOrderId()) {
            index(o, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow);
        }
    }

    /** One key for {@code o}; a key another live record holds is a broken record set (admission never lets it happen). */
    private void index(final CoreOrder o, final long high, final long low) {
        final int h = hash.hash(o.userId, high, low);
        final int held = byClientId.find(h, o.userId, high, low);
        if (held == 0) {
            final int row = clientIds.alloc();
            clientIds.set(row, USER, o.userId);
            clientIds.set(row, HIGH, high);
            clientIds.set(row, LOW, low);
            clientIds.set(row, ORDER, o.orderId);
            byClientId.insert(row, h);
            return;
        }
        final long holder = clientIds.get(held, ORDER);
        if (holder != o.orderId) {
            throw new IllegalStateException("clientOrderId " + high + "/" + low + " of user " + o.userId + " is held by order "
                    + holder + " and by order " + o.orderId);
        }
    }

    private int clientRow(final long userId, final long high, final long low) {
        return byClientId.find(hash.hash(userId, high, low), userId, high, low);
    }

    /** Free the id; with {@code onlyOf} not null only when that order holds it. */
    private void dropClientId(final long userId, final long high, final long low, final CoreOrder onlyOf) {
        final int h = hash.hash(userId, high, low);
        final int row = byClientId.find(h, userId, high, low);
        if (row != 0 && (onlyOf == null || clientIds.get(row, ORDER) == onlyOf.orderId)) {
            byClientId.remove(row, h);
            clientIds.free(row);
        }
    }

    /** An accepted replace names a new clientOrderId: reserve it for the order until the window closes. */
    public void reservePendingClientId(final CoreOrder o) {
        index(o, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow);
    }

    /** The replace window aborted: the reserved id is free again. */
    public void releasePendingClientId(final CoreOrder o) {
        dropClientId(o.userId, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow, o);
    }

    /**
     * The replace window resolved: the order takes the reserved id and gives up its own, which the pending field now
     * holds (the other side of the replace, for the REPLACED event).
     */
    public void adoptPendingClientId(final CoreOrder o) {
        if (o.hasClientOrderId()) {
            dropClientId(o.userId, o.clientOrderIdHigh, o.clientOrderIdLow, null);
        }
        final long oldHigh = o.clientOrderIdHigh;
        final long oldLow = o.clientOrderIdLow;
        o.clientOrderIdHigh = o.pendingClientOrderIdHigh;
        o.clientOrderIdLow = o.pendingClientOrderIdLow;
        o.pendingClientOrderIdHigh = oldHigh;
        o.pendingClientOrderIdLow = oldLow;
    }

    /** Remove a terminal record from every index and recycle it. */
    public void remove(final CoreOrder o) {
        final int h = hash.hash(o.orderId);
        final int row = byId.find(h, o.orderId, 0L, 0L);
        if (row != 0) {
            byId.remove(row, h);
            records.set(row, null);
            live.remove(row);
            ids.remove(o.orderId);
        }
        if (o.hasClientOrderId()) {
            dropClientId(o.userId, o.clientOrderIdHigh, o.clientOrderIdLow, null);
        }
        if (o.hasPendingClientOrderId()) {
            // only when this order holds it (the reserved id of an open window)
            releasePendingClientId(o);
        }
        o.clear();
        pool.set(pooled++, o);
    }

    public CoreOrder get(final long orderId) {
        return records.get(byId.find(hash.hash(orderId), orderId, 0L, 0L)); // row 0 holds no record
    }

    public int size() {
        return byId.size();
    }

    /** Number of live (non-terminal) orders of a user: the slot count. */
    public int openCount(final long userId) {
        return live.openCount(userId);
    }

    /** The live order with this (userId, clientOrderId), or 0. */
    public long activeByClientId(final long userId, final long high, final long low) {
        final int row = clientRow(userId, high, low);
        return row == 0 ? 0L : clientIds.get(row, ORDER);
    }

    /**
     * The live order whose ACCEPTED clientOrderId is (userId, high, low), or 0. Unlike {@link #activeByClientId} an id
     * an open replace has only reserved does not name its order here (cancel by origClientOrderId).
     */
    public long acceptedByClientId(final long userId, final long high, final long low) {
        final long id = activeByClientId(userId, high, low);
        if (id == 0L) {
            return 0L;
        }
        final CoreOrder o = get(id);
        return o != null && o.clientOrderIdHigh == high && o.clientOrderIdLow == low ? id : 0L;
    }

    /**
     * The live orders above {@code afterOrderId}, ascending, as many as {@code out} takes; of one user, or of all when
     * {@code userId} is 0. The cost follows the size of the page, not the number of live orders: at most
     * {@link UserOrders#GAP} orders are read before the first one of a user, and at most one block of {@link LiveIds} per
     * order, and one more, of all users.
     *
     * @return how many
     */
    public int above(final long userId, final long afterOrderId, final CoreOrderView[] out) {
        if (userId == 0L) {
            if (page.length != out.length) {
                page = new long[out.length];
            }
            final int found = ids.above(afterOrderId, page);
            for (int i = 0; i < found; i++) {
                out[i] = get(page[i]);
            }
            return found;
        }
        int n = 0;
        for (int row = live.firstAbove(userId, afterOrderId); row != 0 && n < out.length; row = live.next(row)) {
            out[n++] = records.get(row);
        }
        return n;
    }

    /** Visit live orders in ascending orderId (canonical). Not reentrant. */
    public void forEachByOrderId(final Consumer<CoreOrder> visitor) {
        int n = 0;
        if (scratch.length < byId.size()) {
            scratch = new long[Math.max(byId.size(), scratch.length * 2)];
        }
        for (int row = 1; row <= live.last(); row++) {
            final CoreOrder o = records.get(row);
            if (o != null) {
                scratch[n++] = o.orderId;
            }
        }
        Arrays.sort(scratch, 0, n);
        for (int i = 0; i < n; i++) {
            visitor.accept(get(scratch[i]));
        }
    }

    /** Drop everything (restore into a fresh engine only). */
    public void clear() {
        live = new UserOrders(step, hash, UserOrders.GAP, id -> byId.find(hash.hash(id), id, 0L, 0L));
        ids = new LiveIds(step, hash);
        records = new RefPages<>();
        byId = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return live.orderId(row) == a;
            }
        };
        clientIds = new Rows(2);
        byClientId = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return clientIds.get(row, LOW) == c && clientIds.get(row, HIGH) == b && clientIds.get(row, USER) == a;
            }
        };
    }

    /** The most rows any one index moved in the last add or reserve (test hook). */
    int lastMoves() {
        return Math.max(Math.max(byId.lastMoves(), byClientId.lastMoves()), Math.max(live.lastMoves(), ids.lastMoves()));
    }
}
