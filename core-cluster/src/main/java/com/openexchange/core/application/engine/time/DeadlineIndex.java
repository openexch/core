// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.time;

import java.util.ArrayList;
import java.util.Arrays;

/**
 * The sorted deadline index behind the core's single sweep timer (K3-D). Entries are {@code (deadlineUs, id, kind)}
 * ordered exactly that way, so a sweep pops them in an order that is a pure function of the entries: two replicas, or a
 * replica and its restored twin, pop identically.
 *
 * <p>DERIVED state: it is rebuilt on restore from the replicated records that own the deadlines
 * (GTD {@code expiresAtUs}, replace windows, requestId TTLs, orders held by a start check that is over, the time since
 * nothing matches) and is never serialized itself. The sweep is one-shot per entry: a popped entry is removed before its handler runs, so firing the
 * sweep twice at the same time is idempotent by construction.</p>
 *
 * <p>One sweep pops at most {@link #MOST_REQUESTS} request TTLs and {@link #MOST_ORDERS} order deadlines (GTD, replace); the
 * rest waits for the next one. A replace window only counts a slow replace, so it takes what the GTD orders leave of that
 * limit. Every other kind has no limit and goes first: there are few of them, and each changes a gate or ends a wait. The
 * four are kept apart ({@link EntryTree} each) so that none waits behind a backlog of another: one TTL
 * after a burst all its requests are due at once. The limits are part of the replicated behaviour: every member has to pop
 * the same entries at the same log entry.</p>
 *
 * <p>One offset for all requestId TTLs ({@link #keepRequests}): giving the remembered requests more time costs the same for
 * one and for millions. Every deadline that goes in, comes out or is compared has the offset applied, so the order of a sweep
 * is that of the real deadlines.</p>
 *
 * <p>How late an entry can be: the first sweep comes within one sweep period (100 ms) of the deadline. A sweep that leaves
 * due entries behind asks for the next one at once, with or without other traffic. That timer is already due, so the next
 * sweep comes one round through the log later. The kinds without a limit are always in the first sweep. A GTD order with
 * {@code n} GTD orders before it is in sweep {@code n / 128 + 1}, no matter how many requests and replaces are due: one
 * round through the log plus the work of a sweep for each 128 orders before it. New orders do not push it back, its place is by
 * deadline; they only share the service thread with the sweeps, and one that arrives meanwhile waits for one sweep.</p>
 *
 * <p>One entry of {@link #KIND_HELD} ends every held order of its market in that one sweep, so all of them end at
 * the same log entry. Taking one out of the trigger book costs the logarithm of the number of orders there, whatever their
 * stop prices are. The bound on open orders in the limits record is also the bound on how many one sweep can
 * end.</p>
 *
 * <p>Service-thread only.</p>
 */
public final class DeadlineIndex {

    public static final int KIND_GTD = 1;
    public static final int KIND_REPLACE = 2;
    public static final int KIND_REQUEST_TTL = 3;
    /** The orders of market {@code id} whose end waited for a start check; due at once, so the next sweep ends them. */
    public static final int KIND_HELD = 4;
    /** No forwarder or no bridge is registered; due when the global gate closes for it (id 0). */
    public static final int KIND_NO_MATCHING = 5;

    /** The most request TTLs one sweep pops. */
    public static final int MOST_REQUESTS = 512;
    /** The most GTD orders and replace windows one sweep pops; a GTD order may end there and send its events. */
    public static final int MOST_ORDERS = 128;

    /** Receives a popped or listed entry. */
    public interface Handler {
        void onDue(long deadlineUs, long id, int kind);
    }

    /** The requestId TTLs, each {@link #requestsKept} below its deadline. */
    private final EntryTree requests = new EntryTree();
    private long requestsKept;
    private final EntryTree orders = new EntryTree();
    private final EntryTree replaces = new EntryTree();
    /** Every other kind: no limit. */
    private final EntryTree others = new EntryTree();

    public void add(final long deadlineUs, final long id, final int kind) {
        of(kind).add(stored(deadlineUs, kind), id, kind);
    }

    /** Every requestId TTL of now ends {@code longer} later; one that never ends stays so. */
    public void keepRequests(final long longer) {
        requestsKept += longer;
    }

    /** {@code stored} with the offset; a sum past the end of time is the end of time. */
    public static long kept(final long stored, final long offset) {
        final long deadline = stored + offset;
        return deadline < stored ? Long.MAX_VALUE : deadline;
    }

    /**
     * Remove the exact entry; {@code false} when it was not present (idempotent). A request that never ends has no exact
     * deadline any more once {@link #keepRequests} ran after its insert, so it cannot be removed here. Nobody needs to: a
     * request ends only when it is due, and that one never is.
     */
    public boolean remove(final long deadlineUs, final long id, final int kind) {
        return of(kind).remove(stored(deadlineUs, kind), id, kind);
    }

    private EntryTree of(final int kind) {
        return switch (kind) {
            case KIND_REQUEST_TTL -> requests;
            case KIND_GTD -> orders;
            case KIND_REPLACE -> replaces;
            default -> others;
        };
    }

    private long stored(final long deadlineUs, final int kind) {
        return kind == KIND_REQUEST_TTL ? deadlineUs - requestsKept : deadlineUs;
    }

    /** The real deadline of the first request; the end of time when there is none. */
    private long firstRequest() {
        return requests.isEmpty() ? Long.MAX_VALUE : kept(requests.firstDeadline(), requestsKept);
    }

    public int size() {
        return requests.size() + orders.size() + replaces.size() + others.size();
    }

    public boolean isEmpty() {
        return requests.isEmpty() && orders.isEmpty() && replaces.isEmpty() && others.isEmpty();
    }

    /** Earliest deadline, or {@code Long.MAX_VALUE} when empty. */
    public long firstDeadline() {
        return Math.min(Math.min(firstRequest(), orders.firstDeadline()),
                Math.min(replaces.firstDeadline(), others.firstDeadline()));
    }

    /**
     * Pop the entries with {@code deadline <= nowUs}, removing each BEFORE its handler runs (one-shot; a handler may add new
     * entries, which are considered in the same pass if due). First all kinds without a limit, then requests and GTD orders,
     * up to their limits, then the replace windows with what is left. While both limits hold the order of requests and GTD
     * orders is that of one index; past one of them its entries stay and the other's go on in their own order.
     *
     * @return how many entries were popped
     */
    public int popDue(final long nowUs, final Handler handler) {
        int popped = 0;
        int requestsLeft = MOST_REQUESTS;
        int ordersLeft = MOST_ORDERS;
        while (true) {
            final boolean request = requestsLeft > 0 && firstRequest() <= nowUs && !requests.isEmpty();
            final boolean order = ordersLeft > 0 && orders.firstDeadline() <= nowUs && !orders.isEmpty();
            final EntryTree next;
            if (others.firstDeadline() <= nowUs && !others.isEmpty()) {
                next = others;
            } else if (request && (!order || requests.startsBefore(orders, requestsKept))) {
                next = requests;
                requestsLeft--;
            } else if (order) {
                next = orders;
                ordersLeft--;
            } else if (ordersLeft > 0 && replaces.firstDeadline() <= nowUs && !replaces.isEmpty()) {
                next = replaces;
                ordersLeft--;
            } else {
                return popped;
            }
            popped++;
            final long deadlineUs = next == requests ? firstRequest() : next.firstDeadline();
            final long id = next.firstId();
            final int kind = next.firstKind();
            next.removeFirst();
            handler.onDue(deadlineUs, id, kind);
        }
    }

    /** Visit every entry in index order without removing (state comparisons, diagnostics): a walk over a copy. */
    public void forEach(final Handler handler) {
        final ArrayList<long[]> rest = new ArrayList<>(orders.size() + replaces.size() + others.size());
        orders.forEach((deadlineUs, id, kind) -> rest.add(new long[] {deadlineUs, id, kind}));
        replaces.forEach((deadlineUs, id, kind) -> rest.add(new long[] {deadlineUs, id, kind}));
        others.forEach((deadlineUs, id, kind) -> rest.add(new long[] {deadlineUs, id, kind}));
        rest.sort(Arrays::compare);
        final int[] next = {0};
        requests.forEach((stored, id, kind) -> {
            final long deadlineUs = kept(stored, requestsKept);
            while (next[0] < rest.size() && Arrays.compare(rest.get(next[0]), new long[] {deadlineUs, id, kind}) < 0) {
                visit(rest.get(next[0]++), handler);
            }
            handler.onDue(deadlineUs, id, kind);
        });
        while (next[0] < rest.size()) {
            visit(rest.get(next[0]++), handler);
        }
    }

    private static void visit(final long[] entry, final Handler handler) {
        handler.onDue(entry[0], entry[1], (int) entry[2]);
    }

    public void clear() {
        requests.clear();
        orders.clear();
        replaces.clear();
        others.clear();
    }
}
