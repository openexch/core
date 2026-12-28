// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

import org.agrona.collections.Long2ObjectHashMap;

import java.util.Arrays;
import java.util.function.IntSupplier;

/**
 * Aggregate root for one user's money. It is the <em>only</em> place that mutates that user's
 * balances and holds, so every invariant lives here and cannot be bypassed:
 *
 * <ul>
 *   <li><b>No overdraft</b> — a HOLD or WITHDRAW is rejected when {@code available < amount}.</li>
 *   <li><b>No negative balances</b> — available/locked never go below zero (guarded in every method).</li>
 *   <li><b>Locked is fully accounted</b> — for each asset, {@code locked == Σ remaining} over that
 *       asset's open holds (preserved by construction on every mutation).</li>
 * </ul>
 *
 * <p><b>DDD ↔ zero-alloc:</b> this is a long-lived mutable aggregate — exactly one instance per user,
 * created once and mutated in place. Balances are a dense {@code long[]} indexed by assetId; holds come
 * from the {@link HoldPool} of the engine. Nothing is allocated per operation once the user and its holds
 * exist, except that the map of the holds grows, and shrinks again when most of many holds are gone. Not
 * thread-safe: the engine drives all accounts from a single thread.</p>
 *
 * <p><b>Width:</b> the array has the catalog's width at the time the account was created. The catalog may gain assets
 * later: an asset past the end reads as zero, and the first credit in it grows the array before any balance moves.
 * The width is node-local, never state: nothing durable or client-visible may depend on it. An id outside the catalog
 * throws on a read and on a write alike: a balance nobody lists can never come into being.</p>
 *
 * <p>Cross-account operations (settlement) are coordinated by {@link SettlementService}, which calls
 * this aggregate's {@code settleDebit}/{@code settleCredit} — the account still owns its own side of
 * the mutation and its own invariants.</p>
 */
public final class Account {

    /** The most assets a catalog, and so an account, can ever hold. */
    public static final int MAX_ASSETS = 64;

    /** Visitor for iterating open holds (snapshotting). Not on the hot path. */
    public interface HoldVisitor {
        void visit(long orderId, int assetId, long remaining);
    }

    /** Visitor for iterating non-zero balances (snapshot queries). Not on the hot path. */
    public interface BalanceVisitor {
        void visit(int assetId, long available, long locked);
    }

    private final long userId;
    /** The catalog's asset count now; read only for an asset past the array's end. */
    private final IntSupplier catalogAssets;
    // [avail_0, locked_0, avail_1, locked_1, ...] — index 2*assetId = available, +1 = locked.
    private long[] bal;
    /** A map of this many places, enough for 20 holds, is kept for good. */
    private static final int KEPT_PLACES = 32;

    private Long2ObjectHashMap<Hold> holds = new Long2ObjectHashMap<>();
    private final HoldPool holdPool;
    /** Where this account says that it changed; every write to {@link #bal} and {@link #holds} goes with one. */
    private final LedgerChanges changes;
    private final int slot;
    /** Null until an operator locks the account for the first time. It moves no money, so it marks no change. */
    private AccountLock lock;

    public Account(long userId) {
        this(userId, Asset::count, new LedgerChanges());
    }

    public Account(final long userId, final IntSupplier catalogAssets, final LedgerChanges changes) {
        this(userId, catalogAssets, changes, new HoldPool());
    }

    /** @param holdPool the pool that all accounts of the engine share */
    public Account(final long userId, final IntSupplier catalogAssets, final LedgerChanges changes, final HoldPool holdPool) {
        this.userId = userId;
        this.catalogAssets = catalogAssets;
        this.bal = new long[2 * catalogAssets.getAsInt()];
        this.changes = changes;
        this.slot = changes.newSlot();
        this.holdPool = holdPool;
    }

    /** This account's slot in its {@link LedgerChanges}. */
    public int slot() {
        return slot;
    }

    /** The lock of this account, or null when it never had one. */
    public AccountLock lock() {
        return lock;
    }

    /** Only the engine calls this: it also keeps the list of the locks. */
    public void lock(final AccountLock newLock) {
        this.lock = newLock;
    }

    public boolean withdrawalsBlocked() {
        return lock != null && lock.withdrawals();
    }

    public boolean newOrdersBlocked() {
        return lock != null && lock.newOrders();
    }

    // ---- the only writes to balances and holds; each marks the account as changed ----

    private void move(final int assetId, final long toAvailable, final long toLocked) {
        ensureAsset(assetId);
        bal[2 * assetId] += toAvailable;
        bal[2 * assetId + 1] += toLocked;
        changes.mark(slot);
    }

    private void putHold(final long orderId, final int assetId, final long amount) {
        final Hold h = holdPool.acquire();
        h.set(assetId, amount);
        holds.put(orderId, h);
        changes.mark(slot);
    }

    /** Takes {@code amount} out of the hold. Returns true when that emptied it: it is then removed and recycled. */
    private boolean drawHold(final long orderId, final Hold h, final long amount) {
        h.drawDown(amount);
        changes.mark(slot);
        if (h.remaining() != 0) {
            return false;
        }
        end(orderId, h);
        return true;
    }

    /** Width of this account's array: every asset at or past it has a zero balance. Not the catalog's asset count. */
    public int assetCount() {
        return bal.length / 2;
    }

    /**
     * Make room for {@code assetId}; no balance changes. An operation over more than one account calls this for each of
     * them before its first mutation, so that no growth happens between two of its steps.
     */
    void ensureAsset(final int assetId) {
        if (assetId < 0 || assetId >= bal.length / 2) {
            requireListed(assetId);
            bal = Arrays.copyOf(bal, 2 * (assetId + 1));
        }
    }

    /** The hard end of growth, for an id the array does not hold. Such an id passed a caller's check it should not have. */
    private void requireListed(final int assetId) {
        if (assetId < 0 || assetId >= MAX_ASSETS || assetId >= catalogAssets.getAsInt()) {
            throw new IndexOutOfBoundsException("asset " + assetId + " of user " + userId + " is not in the catalog of "
                    + catalogAssets.getAsInt());
        }
    }

    private long pastTheEnd(final int assetId) {
        requireListed(assetId);
        return 0L;
    }

    public long userId() {
        return userId;
    }

    public long available(int assetId) {
        return assetId >= 0 && assetId < bal.length / 2 ? bal[2 * assetId] : pastTheEnd(assetId);
    }

    public long locked(int assetId) {
        return assetId >= 0 && assetId < bal.length / 2 ? bal[2 * assetId + 1] : pastTheEnd(assetId);
    }

    /** assetId of the hold for {@code orderId}, or -1 if there is no such hold. */
    public int holdAssetId(long orderId) {
        Hold h = holds.get(orderId);
        return h == null ? -1 : h.assetId();
    }

    public long holdRemaining(long orderId) {
        Hold h = holds.get(orderId);
        return h == null ? 0L : h.remaining();
    }

    public boolean hasHold(long orderId) {
        return holds.containsKey(orderId);
    }

    // ---- external boundary ----

    /**
     * Room left before {@code available + locked} would exceed {@link Long#MAX_VALUE} for this asset.
     *
     * <p>This is the headroom every credit must respect. It cannot itself overflow while the
     * no-overflow invariant holds: {@code available + locked <= MAX} implies
     * {@code MAX - available >= locked}, so the subtraction stays non-negative.</p>
     */
    public long headroom(int assetId) {
        return Long.MAX_VALUE - available(assetId) - locked(assetId);
    }

    /**
     * Credit available balance. Rejects a non-positive amount, or one that would overflow the
     * asset's total; never creates a hold.
     */
    public RejectReason deposit(int assetId, long amount) {
        if (amount <= 0) {
            return RejectReason.INVALID_AMOUNT;
        }
        if (amount > headroom(assetId)) {
            return RejectReason.BALANCE_OVERFLOW; // mutate nothing — a wrap here is silent corruption
        }
        move(assetId, amount, 0L);
        return RejectReason.NONE;
    }

    /** Debit available balance. Rejects a non-positive amount or an overdraft. */
    public RejectReason withdraw(int assetId, long amount) {
        if (amount <= 0) {
            return RejectReason.INVALID_AMOUNT;
        }
        if (available(assetId) < amount) {
            return RejectReason.INSUFFICIENT_FUNDS; // always taken for an asset past the array's end: amount > 0
        }
        move(assetId, -amount, 0L);
        return RejectReason.NONE;
    }

    // ---- holds ----

    /**
     * Reserve {@code amount} of {@code assetId} for {@code orderId} (available -> locked).
     *
     * <p><b>Create vs. top-up.</b> If no hold exists for {@code orderId} this creates one (the common
     * case: the order engine allocates monotonic order ids). If a hold for {@code orderId} <em>already
     * exists</em> this is an atomic <b>top-up</b> that adds {@code amount} to the existing reservation:
     * this is how an <em>amend</em> that raises an order's reserved value is expressed — the order engine
     * places the amend's hold <b>delta</b> under the same {@code orderId}. The order engine is the only
     * caller, so a duplicate {@code orderId} is always a genuine incremental reservation, never an
     * accidental double-debit.</p>
     *
     * <p>This top-up contract exists to close a real corruption bug: the previous behaviour overwrote the
     * hold reference on a duplicate {@code orderId} while still debiting available, silently leaking the
     * first hold's residual and breaking the {@code locked == Σ remaining} invariant.</p>
     *
     * <p><b>Rejections mutate nothing:</b></p>
     * <ul>
     *   <li>non-positive {@code amount} -> {@link RejectReason#INVALID_AMOUNT};</li>
     *   <li>top-up whose {@code assetId} differs from the existing hold's asset ->
     *       {@link RejectReason#INVALID_AMOUNT} (a hold reserves exactly one asset);</li>
     *   <li>{@code available < amount} (create or top-up) -> {@link RejectReason#INSUFFICIENT_FUNDS}.</li>
     * </ul>
     *
     * <p>On accept (create or top-up): {@code available -= amount; locked += amount; remaining += amount}
     * — so {@code locked == Σ remaining} is preserved on every path.</p>
     */
    public RejectReason hold(long orderId, int assetId, long amount) {
        if (amount <= 0) {
            return RejectReason.INVALID_AMOUNT;
        }
        Hold existing = holds.get(orderId);
        if (existing != null) {
            // Top-up an existing reservation (amend delta). A hold reserves exactly one asset.
            if (existing.assetId() != assetId) {
                return RejectReason.INVALID_AMOUNT; // cross-asset top-up is illegal — mutate nothing
            }
            if (available(assetId) < amount) {
                return RejectReason.INSUFFICIENT_FUNDS; // overdraft — mutate nothing
            }
            move(assetId, -amount, amount);
            existing.topUp(amount); // the move above marked the change
            return RejectReason.NONE;
        }
        // Create a fresh hold.
        if (available(assetId) < amount) {
            return RejectReason.INSUFFICIENT_FUNDS; // so every hold's asset is inside the array
        }
        move(assetId, -amount, amount);
        putHold(orderId, assetId, amount);
        return RejectReason.NONE;
    }

    /**
     * Release part or all of a hold's residual (locked -> available). {@code amount < 0} releases the
     * full remaining reservation. Removes (and recycles) the hold once nothing is left. Returns the
     * amount actually released (0 if there is no such hold).
     */
    public long release(long orderId, long amount) {
        Hold h = holds.get(orderId);
        if (h == null) {
            return 0L;
        }
        int assetId = h.assetId();
        long rel = (amount < 0) ? h.remaining() : Math.min(amount, h.remaining());
        move(assetId, rel, -rel);
        drawHold(orderId, h, rel);
        return rel;
    }

    // ---- settlement (called by SettlementService; the account owns its own side) ----

    /**
     * Result of one settle debit — reusable holder (single engine thread), written by
     * {@link #settleDebit}. A nonzero field means the hold could not fully cover the leg.
     */
    public static final class SettleDebitResult {
        /** Could not be moved because the order's hold was missing, short or in another asset: a reportable breach. */
        public long uncovered;
        /**
         * Amount the COUNTERPARTY of this leg could not receive, because crediting it would have
         * overflowed their balance for that asset. Set by {@link SettlementService}, not by
         * {@link Account#settleDebit}, since it belongs to the other side of the same leg. Also a
         * conservation breach, and reported the same way.
         */
        public long uncredited;
        /**
         * TRUE when this debit left the order's hold with {@code remaining == 0} and it was therefore
         * removed and recycled (mirroring {@link Account#release}). Normal-path bookkeeping, NOT a
         * fault — {@link #faulted()} is unaffected.
         */
        public boolean reapedExhaustedHold;

        void reset() {
            uncovered = 0;
            uncredited = 0;
            reapedExhaustedHold = false;
        }

        /** The PAYER side fell short: the hold could not cover the leg. */
        public boolean debitFaulted() {
            return uncovered != 0;
        }

        /** Either side of this leg breached conservation. */
        public boolean faulted() {
            return debitFaulted() || uncredited != 0;
        }
    }

    /**
     * Debit {@code amount} of {@code assetId} for a settle leg from the order's hold, and from nothing else.
     *
     * <p>The trade apply binds every trade to its orders before any money moves, and that binding requires the hold to be
     * in {@code assetId} and to cover {@code amount}; so the whole amount comes out of the order's hold (locked). If a hold
     * still falls short (an invariant breach inside core), the available balance is NOT touched: the shortfall is
     * reported in {@code out.uncovered} and never thrown. A throw here would poison the replicated log and re-crash the
     * service on every replay; a deterministic partial debit and a loud {@code SettleFault} keep the ledger live and the
     * breach observable. Conservation stays intact because the caller credits the counterparty exactly what was debited:
     * {@code amount - out.uncovered}.</p>
     *
     * <p>If the draw leaves the hold with {@code remaining == 0} the hold is removed and recycled,
     * exactly mirroring {@link #release} — an exhausted hold never lingers as a tombstone waiting for
     * a terminal release that may never arrive. Reported via {@code out.reapedExhaustedHold} (not a
     * fault).</p>
     *
     * @return the amount actually debited ({@code amount - out.uncovered})
     */
    public long settleDebit(long orderId, int assetId, long amount, SettleDebitResult out) {
        out.reset();
        long fromHold = 0;
        Hold h = holds.get(orderId);
        if (h != null && h.assetId() == assetId) {
            fromHold = Math.min(h.remaining(), amount);
            // Defensive clamp: locked == Σ remaining structurally; never let locked go negative.
            fromHold = Math.min(fromHold, bal[2 * assetId + 1]);
            move(assetId, 0L, -fromHold);
            // Exactly mirrors release(): an exhausted hold is removed and recycled, never left
            // behind as a remaining=0 tombstone. Defense-in-depth — a fully-filled order whose
            // terminal never arrives (e.g. the ME's missing maker terminal) must not leak
            // its hold. Pure map bookkeeping: balances are untouched, and a later hold() with the
            // same orderId is a fresh reservation, exactly as after a full release().
            out.reapedExhaustedHold = drawHold(orderId, h, fromHold);
        }
        out.uncovered = amount - fromHold;
        return fromHold;
    }

    /**
     * Credit a settle leg's proceeds into available. The amount is what the payer actually paid.
     *
     * <p>A settle cannot be rejected — the trade already happened — so an overflow is handled the same
     * way {@link #settleDebit} handles an uncoverable debit: credit what fits, report the rest, never
     * throw. A throw would poison the replicated log and re-crash the service on every replay, and a
     * silent wrap would turn the payee's balance negative with nothing recorded anywhere.</p>
     *
     * @return the amount that could NOT be credited — normally 0, nonzero only when this asset's total
     *         for this account has reached {@link Long#MAX_VALUE}, which the engine reports as a
     *         {@code SettleFault}
     */
    public long settleCredit(int assetId, long amount) {
        final long credited = Math.min(amount, headroom(assetId));
        move(assetId, credited, 0L);
        return amount - credited;
    }

    // ---- snapshot support (infrastructure/persistence adapter reads/writes through these) ----

    /** Restore a balance pair verbatim (deserialize). */
    public void restoreBalance(int assetId, long available, long locked) {
        move(assetId, available - available(assetId), locked - locked(assetId));
        changes.forget(slot);
    }

    /** Restore a hold verbatim (deserialize). */
    public void restoreHold(long orderId, int assetId, long remaining) {
        ensureAsset(assetId);
        putHold(orderId, assetId, remaining);
        changes.forget(slot);
    }

    /** How many assets have a non-zero balance: what {@link #forEachNonZeroBalance} visits. */
    public int nonZeroBalanceCount() {
        int n = 0;
        for (int i = 0; i < bal.length; i += 2) {
            if (bal[i] != 0L || bal[i + 1] != 0L) {
                n++;
            }
        }
        return n;
    }

    public int holdCount() {
        return holds.size();
    }

    /**
     * Visit every open hold in hash-table order. Boxes the key — not hot-path. Use only where the
     * result is order-insensitive (sums, invariant checks): the order is a function of this account's
     * hold HISTORY, not of its state, because the map keeps its grown capacity after removals and
     * compacts on delete. Anything durable or client-visible must use {@link #forEachHoldByOrderId}.
     */
    public void forEachHold(HoldVisitor v) {
        holds.forEach((orderId, h) -> v.visit(orderId, h.assetId(), h.remaining()));
    }

    /**
     * Visit every open hold in ascending {@code orderId} order, so the traversal is a pure function of
     * state. This is the one to use for the snapshot and for client-facing queries: a hold map that
     * has seen releases iterates differently from one rebuilt by a restore, even when both hold exactly
     * the same reservations, and a snapshot whose bytes depend on that cannot be compared across nodes.
     *
     * <p>Allocates one {@code long[]} per call. Snapshot/query paths only — never the money path — and
     * strictly less than the per-hold garbage the sorted query paths used to make.</p>
     */
    public void forEachHoldByOrderId(HoldVisitor v) {
        final int size = holds.size();
        if (size == 0) {
            return;
        }
        final long[] orderIds = new long[size];
        final int[] n = {0};
        holds.forEach((orderId, h) -> orderIds[n[0]++] = orderId);
        Arrays.sort(orderIds);
        for (int i = 0; i < orderIds.length; i++) {
            final Hold h = holds.get(orderIds[i]);
            v.visit(orderIds[i], h.assetId(), h.remaining());
        }
    }

    /**
     * Visit every asset with a non-zero available or locked balance, in ascending assetId order
     * (the dense array's natural, deterministic order). Snapshot-query use only — not hot-path.
     */
    public void forEachNonZeroBalance(BalanceVisitor v) {
        for (int assetId = 0; assetId < assetCount(); assetId++) {
            long available = bal[2 * assetId];
            long locked = bal[2 * assetId + 1];
            if (available != 0L || locked != 0L) {
                v.visit(assetId, available, locked);
            }
        }
    }

    /**
     * The hold has ended. The map never gets smaller by itself, so an account would keep the memory of the most holds it
     * ever had. With seven of eight places empty it moves to one of a quarter of the places, which is then at most half full:
     * the next growth is as far away as the next step down.
     */
    private void end(final long orderId, final Hold h) {
        holds.remove(orderId);
        holdPool.recycle(h);
        final int places = holds.capacity();
        if (places > KEPT_PLACES && holds.size() <= places / 8) {
            final Long2ObjectHashMap<Hold> smaller = new Long2ObjectHashMap<>(places / 4, holds.loadFactor());
            holds.forEachLong(smaller::put);
            holds = smaller;
        }
    }
}
