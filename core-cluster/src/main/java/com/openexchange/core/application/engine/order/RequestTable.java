// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.LongWork;
import com.openexchange.core.application.engine.time.DeadlineIndex;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * The replicated requestId table (lifecycle B6, critic D5): (userId, requestId) → the decision the core
 * took, kept for a time on the single deadline index. The replicated limits record holds that time, one for order requests
 * (create, cancel, amend, quarantine exit) and one for money requests (deposit, withdraw). A replay with an equal payload
 * fingerprint returns the stored decision; a different fingerprint is REQUEST_ID_PAYLOAD_MISMATCH. Layout
 * section 6, ascending (userId, high, low).
 *
 * <p>The limits record bounds the table for the whole engine: at {@code maxRememberedRequests} rows a new create is refused,
 * and at a quarter more every other request that would be remembered ({@link OrderEngine#noRoomFor}). A create or an
 * amend is remembered only once it has passed the rate check and was counted there, so a request that the rate limit
 * refuses takes no row and the same requestId may be sent again in the next window.</p>
 *
 * <p>A cancel is remembered only when it is the first of its order (F_CANCEL_PENDING is never cleared): a repeat of it finds
 * the order with its cancel pending and needs no row of its own. Rows that are due but wait for a sweep
 * ({@link DeadlineIndex}) no longer answer, and still count for the bound until the sweep has taken them out. Money
 * requests come from operator and treasury sessions only.</p>
 *
 * <p>The rows are longs on pages, found through two {@link RowIndex}es (key, requestSeq): no command does work in
 * proportion to the number of rows, and a remembered request is no object. An {@link Entry} handed out is a copy. Only a
 * snapshot walks and sorts the whole table.</p>
 *
 * <p>{@link #keep} gives every remembered decision more time by one offset, without a walk. The offset is in no image: an
 * entry handed out has it in its {@code expiresAtUs}, and a restored table starts again without one.</p>
 */
public final class RequestTable {

    public static final int ENTRY_BYTES = 8 * 3 + 8 + 8 + 8 + 8 + 1 + 1;

    /** Kind of command the decision belongs to (byte). */
    public static final int KIND_CREATE = 1;
    public static final int KIND_CANCEL = 2;
    public static final int KIND_AMEND = 3;
    public static final int KIND_DEPOSIT = 4;
    public static final int KIND_WITHDRAW = 5;
    /** An operator's quarantine exit, keyed by the order's owner; never the owner's own cancel. */
    public static final int KIND_QUARANTINE_EXIT = 6;
    /** An ADMIN's cancel of a user's order, keyed by the order's owner; never the owner's own cancel. */
    public static final int KIND_ADMIN_CANCEL = 7;

    public static final class Entry {
        public long userId;
        public long high;
        public long low;
        public long requestSeq;    // the deadline-index id
        public long fingerprint;
        public long expiresAtUs;   // as of the hand-out
        public long orderId;       // decision payload (order id, or the money amount for deposits)
        public byte kind;
        public byte reason;        // CoreRejectReason / RejectReason code; 0 = accepted

        /** The key spans operations. Deposits and withdrawals intentionally share the stored fingerprint format. */
        public boolean matches(final int operation, final long payload) {
            return kind == operation && fingerprint == payload;
        }

        /** Entries are copies, so two of the same stored decision are equal by value. */
        @Override
        public boolean equals(final Object other) {
            return other instanceof Entry && userId == ((Entry) other).userId && high == ((Entry) other).high
                    && low == ((Entry) other).low && requestSeq == ((Entry) other).requestSeq
                    && fingerprint == ((Entry) other).fingerprint && expiresAtUs == ((Entry) other).expiresAtUs
                    && orderId == ((Entry) other).orderId && kind == ((Entry) other).kind && reason == ((Entry) other).reason;
        }

        @Override
        public int hashCode() {
            return Objects.hash(userId, high, low, requestSeq);
        }
    }

    // a row's columns; the last one packs kind (bits 0-7), reason (8-15), the two IN_ marks and the key's hash (32-63)
    private static final int USER = 0;
    private static final int HIGH = 1;
    private static final int LOW = 2;
    private static final int SEQ = 3;
    private static final int FINGERPRINT = 4;
    private static final int EXPIRES = 5; // without the offset `kept`
    private static final int ORDER = 6;
    private static final int META = 7;
    private static final long IN_KEYS = 1L << 16;
    private static final long IN_SEQS = 1L << 17;

    /** The sort serves the client once for this many rows (a power of two, less one): well below a millisecond of work. */
    private static final int SERVE_MASK = (1 << 14) - 1;

    private final KeyHash hash;
    private final Rows rows = new Rows(3);
    private final RowIndex byKey;
    private final RowIndex bySeq;
    private long nextRequestSeq = 1L;
    private long kept;
    private long hashedUser;
    private long hashedHigh;
    private long hashedLow;
    private int hashed;

    public RequestTable() {
        this(RowIndex.STEP, KeyHash.PROCESS);
    }

    /** Tests choose the growth step (the bound's negative control) and the hash secret. */
    RequestTable(final int step, final KeyHash hash) {
        this.hash = hash;
        byKey = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return rows.get(row, LOW) == c && rows.get(row, HIGH) == b && rows.get(row, USER) == a;
            }
        };
        bySeq = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return rows.get(row, SEQ) == a;
            }
        };
        hashed = hash.hash(0L, 0L, 0L);
    }

    /** The stored decision as a copy (later changes of the table do not reach it), or null. */
    public Entry get(final long userId, final long high, final long low) {
        final int row = byKey.find(keyHash(userId, high, low), userId, high, low);
        return row == 0 ? null : copy(row);
    }

    /** Every decision remembered now is kept {@code longer}. */
    public void keep(final long longer) {
        kept += longer;
    }

    /** A command asks for its key first and then stores it: the second hash is the first one, kept. */
    private int keyHash(final long userId, final long high, final long low) {
        if (userId != hashedUser || high != hashedHigh || low != hashedLow) {
            hashedUser = userId;
            hashedHigh = high;
            hashedLow = low;
            hashed = hash.hash(userId, high, low);
        }
        return hashed;
    }

    public int size() {
        return byKey.size();
    }

    public long nextRequestSeq() {
        return nextRequestSeq;
    }

    /** Restore only. */
    public void setNextRequestSeq(final long v) {
        nextRequestSeq = v;
    }

    /** Record a decision; returns its requestSeq, the deadline-index id for the TTL. */
    public long put(final long userId, final long high, final long low, final long fingerprint, final long expiresAtUs,
                    final int kind, final long orderId, final int reason) {
        final long seq = nextRequestSeq++;
        insert(userId, high, low, seq, fingerprint, expiresAtUs, orderId, (byte) kind, (byte) reason);
        return seq;
    }

    /** Restore one row (snapshot section 6); {@code e} is copied. */
    public void restore(final Entry e) {
        insert(e.userId, e.high, e.low, e.requestSeq, e.fingerprint, e.expiresAtUs, e.orderId, e.kind, e.reason);
    }

    /**
     * A key or a requestSeq the table already holds passes to the new row. Admission never repeats either; a restored image
     * could, and then the row that lost its key still expires by its seq.
     */
    private void insert(final long userId, final long high, final long low, final long seq, final long fingerprint,
                        final long expiresAtUs, final long orderId, final byte kind, final byte reason) {
        final int keyHash = keyHash(userId, high, low);
        final int sameKey = byKey.find(keyHash, userId, high, low);
        if (sameKey != 0) {
            leave(byKey, sameKey, keyHash, IN_KEYS);
        }
        final int sameSeq = bySeq.find((int) seq, seq, 0L, 0L);
        if (sameSeq != 0) {
            leave(bySeq, sameSeq, (int) seq, IN_SEQS);
        }
        final int row = rows.alloc();
        rows.set(row, USER, userId);
        rows.set(row, HIGH, high);
        rows.set(row, LOW, low);
        rows.set(row, SEQ, seq);
        rows.set(row, FINGERPRINT, fingerprint);
        rows.set(row, EXPIRES, expiresAtUs - kept);
        rows.set(row, ORDER, orderId);
        rows.set(row, META, (kind & 0xFFL) | (reason & 0xFFL) << 8 | IN_KEYS | IN_SEQS | (long) keyHash << 32);
        byKey.insert(row, keyHash);
        bySeq.insert(row, (int) seq); // no hash: the core hands the seqs out one by one, a client cannot choose them
    }

    /** Take {@code row} out of one index; the row is free once it is in neither. */
    private void leave(final RowIndex index, final int row, final int hash, final long mark) {
        index.remove(row, hash);
        final long meta = rows.get(row, META) & ~mark;
        if ((meta & (IN_KEYS | IN_SEQS)) != 0) {
            rows.set(row, META, meta);
        } else {
            rows.set(row, META, 0L);
            rows.free(row);
        }
    }

    /** Whether a kind is a money request; the others are order requests. */
    static boolean isMoney(final int kind) {
        return kind == KIND_DEPOSIT || kind == KIND_WITHDRAW;
    }

    /** The TTL fired for {@code requestSeq}: drop the entry. False when the table does not hold it. */
    public boolean expire(final long requestSeq) {
        final int row = bySeq.find((int) requestSeq, requestSeq, 0L, 0L);
        if (row == 0) {
            return false;
        }
        final long meta = rows.get(row, META);
        final int keyRow = (meta & IN_KEYS) != 0 ? row
                : byKey.find((int) (meta >>> 32), rows.get(row, USER), rows.get(row, HIGH), rows.get(row, LOW));
        if (keyRow != 0) {
            leave(byKey, keyRow, (int) (meta >>> 32), IN_KEYS);
        }
        leave(bySeq, row, (int) requestSeq, IN_SEQS);
        return true;
    }

    /** Visit in ascending (userId, high, low). The visitor may keep the entries: each is its own copy. */
    public void forEachOrdered(final Consumer<Entry> visitor) {
        final int[] ordered = orderedRows();
        for (final int row : ordered) {
            visitor.accept(copy(row));
        }
    }

    /** A copy of every entry, in the order of {@link #forEachOrdered}. */
    public List<Entry> all() {
        final List<Entry> out = new ArrayList<>(size());
        forEachOrdered(out::add);
        return out;
    }

    private Entry copy(final int row) {
        final Entry e = new Entry();
        e.userId = rows.get(row, USER);
        e.high = rows.get(row, HIGH);
        e.low = rows.get(row, LOW);
        e.requestSeq = rows.get(row, SEQ);
        e.fingerprint = rows.get(row, FINGERPRINT);
        e.expiresAtUs = DeadlineIndex.kept(rows.get(row, EXPIRES), kept);
        e.orderId = rows.get(row, ORDER);
        final long meta = rows.get(row, META);
        e.kind = (byte) meta;
        e.reason = (byte) (meta >>> 8);
        return e;
    }

    /**
     * The rows in ascending key order: a bottom-up merge sort of the row numbers (work in proportion to the table). Over
     * millions of rows it takes seconds, so it serves the client on the way, which may also end it: it only reads.
     */
    private int[] orderedRows() {
        int[] from = new int[size()];
        int n = 0;
        for (int row = 1; row <= rows.last(); row++) {
            if ((rows.get(row, META) & IN_KEYS) != 0) {
                from[n++] = row;
            }
            if ((row & SERVE_MASK) == SERVE_MASK) {
                LongWork.serve();
            }
        }
        int[] to = new int[n];
        for (long width = 1; width < n; width *= 2) {
            for (long lo = 0; lo < n; lo += 2 * width) {
                final int mid = (int) Math.min(lo + width, n);
                final int end = (int) Math.min(lo + 2 * width, n);
                int i = (int) lo;
                int j = mid;
                for (int k = i; k < end; k++) {
                    to[k] = j >= end || (i < mid && compareKeys(from[i], from[j]) <= 0) ? from[i++] : from[j++];
                    if ((k & SERVE_MASK) == SERVE_MASK) {
                        LongWork.serve();
                    }
                }
            }
            final int[] swap = from;
            from = to;
            to = swap;
        }
        return from;
    }

    private int compareKeys(final int x, final int y) {
        int c = Long.compare(rows.get(x, USER), rows.get(y, USER));
        if (c == 0) {
            c = Long.compare(rows.get(x, HIGH), rows.get(y, HIGH));
        }
        return c != 0 ? c : Long.compare(rows.get(x, LOW), rows.get(y, LOW));
    }

    /** The most rows any one index moved in the last put or restore (test hook). */
    int lastMoves() {
        return Math.max(byKey.lastMoves(), bySeq.lastMoves());
    }
}
