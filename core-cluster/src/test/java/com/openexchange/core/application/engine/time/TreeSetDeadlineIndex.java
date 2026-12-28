// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.time;

import java.util.TreeSet;

/** The deadline index as it was on java.util.TreeSet: the oracle of {@link DeadlineIndexModelTest}. */
final class TreeSetDeadlineIndex {

    private record Entry(long deadlineUs, long id, int kind) implements Comparable<Entry> {
        @Override
        public int compareTo(final Entry o) {
            int c = Long.compare(deadlineUs, o.deadlineUs);
            if (c == 0) {
                c = Long.compare(id, o.id);
            }
            if (c == 0) {
                c = Integer.compare(kind, o.kind);
            }
            return c;
        }
    }

    private final TreeSet<Entry> entries = new TreeSet<>();
    private final Entry probe = new Entry(0, 0, 0); // never inserted; compareTo is all remove needs

    public void add(final long deadlineUs, final long id, final int kind) {
        entries.add(new Entry(deadlineUs, id, kind));
    }

    /** Remove the exact entry; {@code false} when it was not present (idempotent). */
    public boolean remove(final long deadlineUs, final long id, final int kind) {
        return entries.remove(new Entry(deadlineUs, id, kind));
    }

    /** The walk that the offset of {@link DeadlineIndex#keepRequests} stands for. */
    public void keepRequests(final long longer) {
        final TreeSet<Entry> all = new TreeSet<>();
        for (final Entry e : entries) {
            all.add(e.kind == DeadlineIndex.KIND_REQUEST_TTL ? new Entry(e.deadlineUs + longer, e.id, e.kind) : e);
        }
        entries.clear();
        entries.addAll(all);
    }

    public int size() {
        return entries.size();
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /** Earliest deadline, or {@code Long.MAX_VALUE} when empty. */
    public long firstDeadline() {
        return entries.isEmpty() ? Long.MAX_VALUE : entries.first().deadlineUs;
    }

    /**
     * Pop every entry with {@code deadline <= nowUs} in index order, removing each BEFORE its handler
     * runs (one-shot; a handler may add new entries, which are considered in the same pass if due).
     *
     * @return how many entries were popped
     */
    public int popDue(final long nowUs, final DeadlineIndex.Handler handler) {
        int n = 0;
        while (!entries.isEmpty()) {
            final Entry first = entries.first();
            if (first.deadlineUs > nowUs) {
                break;
            }
            entries.pollFirst();
            n++;
            handler.onDue(first.deadlineUs, first.id, first.kind);
        }
        return n;
    }

    /** Visit every entry in index order without removing (state comparisons, diagnostics). */
    public void forEach(final DeadlineIndex.Handler handler) {
        for (final Entry e : entries) {
            handler.onDue(e.deadlineUs, e.id, e.kind);
        }
    }

    public void clear() {
        entries.clear();
    }
}
