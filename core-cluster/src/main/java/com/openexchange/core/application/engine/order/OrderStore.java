// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import org.agrona.collections.Long2ObjectHashMap;
import org.agrona.collections.LongHashSet;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The live order records and their DERIVED indexes: per-user open set (the one slot definition, lifecycle
 * B9#4) and the (userId, clientOrderId) index of ACTIVE orders. That index holds every live record's clientOrderId and,
 * while a replace that names a new one is open, that new one too ({@link CoreOrder#pendingClientOrderIdHigh}): the id
 * is reserved for the order until the window resolves or aborts. Only the records are serialized (layout
 * section 2, ascending orderId); every index is rebuilt from them on restore, so the bytes are a function
 * of state. Service-thread only; pooled records; sorted scratch for canonical traversal.
 */
public final class OrderStore {

    /** Composite key for the active clientOrderId index (allocated per lookup; off the µs-critical path for now). */
    private record ClientKey(long userId, long high, long low) { }

    private final Long2ObjectHashMap<CoreOrder> byId = new Long2ObjectHashMap<>();
    private final Long2ObjectHashMap<LongHashSet> openByUser = new Long2ObjectHashMap<>();
    private final Map<ClientKey, Long> byClientId = new HashMap<>();
    private final ArrayDeque<CoreOrder> pool = new ArrayDeque<>();
    private long[] scratch = new long[256];

    public CoreOrder acquire() {
        final CoreOrder o = pool.pollFirst();
        return o == null ? new CoreOrder() : o;
    }

    /** Insert a live record and index it. */
    public void add(final CoreOrder o) {
        byId.put(o.orderId, o);
        openByUser.computeIfAbsent(o.userId, k -> new LongHashSet()).add(o.orderId);
        if (o.hasClientOrderId()) {
            index(o, o.clientOrderIdHigh, o.clientOrderIdLow);
        }
        if (o.hasPendingClientOrderId()) {
            index(o, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow);
        }
    }

    /** One key for {@code o}; a key another live record holds is a broken record set (admission never lets it happen). */
    private void index(final CoreOrder o, final long high, final long low) {
        final Long holder = byClientId.putIfAbsent(new ClientKey(o.userId, high, low), o.orderId);
        if (holder != null && holder != o.orderId) {
            throw new IllegalStateException("clientOrderId " + high + "/" + low + " of user " + o.userId + " is held by order "
                    + holder + " and by order " + o.orderId);
        }
    }

    /** An accepted replace names a new clientOrderId: reserve it for the order until the window closes. */
    public void reservePendingClientId(final CoreOrder o) {
        index(o, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow);
    }

    /** The replace window aborted: the reserved id is free again. */
    public void releasePendingClientId(final CoreOrder o) {
        byClientId.remove(new ClientKey(o.userId, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow), o.orderId);
    }

    /**
     * The replace window resolved: the order takes the reserved id and gives up its own, which the pending field now
     * holds (the other side of the replace, for the REPLACED event).
     */
    public void adoptPendingClientId(final CoreOrder o) {
        if (o.hasClientOrderId()) {
            byClientId.remove(new ClientKey(o.userId, o.clientOrderIdHigh, o.clientOrderIdLow));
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
        byId.remove(o.orderId);
        final LongHashSet open = openByUser.get(o.userId);
        if (open != null) {
            open.remove(o.orderId);
            if (open.isEmpty()) {
                openByUser.remove(o.userId);
            }
        }
        if (o.hasClientOrderId()) {
            byClientId.remove(new ClientKey(o.userId, o.clientOrderIdHigh, o.clientOrderIdLow));
        }
        if (o.hasPendingClientOrderId()) {
            // only when this order holds it (the reserved id of an open window)
            byClientId.remove(new ClientKey(o.userId, o.pendingClientOrderIdHigh, o.pendingClientOrderIdLow), o.orderId);
        }
        o.clear();
        pool.offerFirst(o);
    }

    public CoreOrder get(final long orderId) {
        return byId.get(orderId);
    }

    public int size() {
        return byId.size();
    }

    /** Number of live (non-terminal) orders of a user: the slot count. */
    public int openCount(final long userId) {
        final LongHashSet open = openByUser.get(userId);
        return open == null ? 0 : open.size();
    }

    /** The live order with this (userId, clientOrderId), or 0. */
    public long activeByClientId(final long userId, final long high, final long low) {
        final Long id = byClientId.get(new ClientKey(userId, high, low));
        return id == null ? 0L : id;
    }

    /**
     * The live order whose ACCEPTED clientOrderId is (userId, high, low), or 0. Unlike {@link #activeByClientId} an id
     * an open replace has only reserved does not name its order here (cancel by origClientOrderId).
     */
    public long acceptedByClientId(final long userId, final long high, final long low) {
        final Long id = byClientId.get(new ClientKey(userId, high, low));
        if (id == null) {
            return 0L;
        }
        final CoreOrder o = byId.get(id);
        return o != null && o.clientOrderIdHigh == high && o.clientOrderIdLow == low ? id : 0L;
    }

    /** Visit live orders in ascending orderId (canonical). Not reentrant. */
    public void forEachByOrderId(final Consumer<CoreOrder> visitor) {
        int n = 0;
        if (scratch.length < byId.size()) {
            scratch = new long[Math.max(byId.size(), scratch.length * 2)];
        }
        for (final CoreOrder o : byId.values()) {
            scratch[n++] = o.orderId;
        }
        Arrays.sort(scratch, 0, n);
        for (int i = 0; i < n; i++) {
            visitor.accept(byId.get(scratch[i]));
        }
    }

    /** Drop everything (restore into a fresh engine only). */
    public void clear() {
        byId.clear();
        openByUser.clear();
        byClientId.clear();
    }
}
