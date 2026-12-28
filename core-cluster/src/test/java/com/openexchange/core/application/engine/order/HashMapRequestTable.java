// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** The request table as it was on java.util.HashMap: the oracle of {@link RequestTableModelTest}. */
final class HashMapRequestTable {

    private record Key(long userId, long high, long low) { }

    private final Map<Key, RequestTable.Entry> entries = new HashMap<>();
    private final Map<Long, RequestTable.Entry> bySeq = new HashMap<>();
    private long nextRequestSeq = 1L;
    private final ArrayList<RequestTable.Entry> scratch = new ArrayList<>();

    public RequestTable.Entry get(final long userId, final long high, final long low) {
        return entries.get(new Key(userId, high, low));
    }

    public int size() {
        return entries.size();
    }

    public long nextRequestSeq() {
        return nextRequestSeq;
    }

    /** Restore only. */
    public void setNextRequestSeq(final long v) {
        nextRequestSeq = v;
    }

    /** Record a decision; returns the entry (its requestSeq is the deadline-index id for the TTL). */
    public RequestTable.Entry put(final long userId, final long high, final long low, final long fingerprint, final long expiresAtUs,
                     final int kind, final long orderId, final int reason) {
        final RequestTable.Entry e = new RequestTable.Entry();
        e.userId = userId; e.high = high; e.low = low; e.requestSeq = nextRequestSeq++;
        e.fingerprint = fingerprint; e.expiresAtUs = expiresAtUs; e.kind = (byte) kind; e.orderId = orderId; e.reason = (byte) reason;
        insert(e);
        return e;
    }

    /** Restore one row (snapshot section 6). */
    public void restore(final RequestTable.Entry e) {
        insert(e);
    }

    private void insert(final RequestTable.Entry e) {
        entries.put(new Key(e.userId, e.high, e.low), e);
        bySeq.put(e.requestSeq, e);
    }

    /** The TTL fired for {@code requestSeq}: drop the entry. Returns the removed entry or null. */
    public RequestTable.Entry expire(final long requestSeq) {
        final RequestTable.Entry e = bySeq.remove(requestSeq);
        if (e == null) {
            return null;
        }
        entries.remove(new Key(e.userId, e.high, e.low));
        return e;
    }

    /** Visit in ascending (userId, high, low). Not reentrant. */
    public void forEachOrdered(final Consumer<RequestTable.Entry> visitor) {
        scratch.clear();
        scratch.addAll(entries.values());
        scratch.sort(Comparator.<RequestTable.Entry>comparingLong(e -> e.userId).thenComparingLong(e -> e.high).thenComparingLong(e -> e.low));
        for (int i = 0; i < scratch.size(); i++) {
            visitor.accept(scratch.get(i));
        }
        scratch.clear();
    }

    /** Every entry (unordered) for index rebuilds. */
    public List<RequestTable.Entry> all() {
        return new ArrayList<>(entries.values());
    }
}
