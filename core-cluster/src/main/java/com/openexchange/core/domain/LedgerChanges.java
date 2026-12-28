// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

import java.util.Arrays;

/**
 * When each user's balances or holds last changed, as log positions: what lets a reader of the ledger ask only for the
 * users that moved since its last read. One {@code long} per account, in pages so that growing copies none of them, and one
 * for the whole ledger.
 *
 * <p>{@link Account} writes it, inside the only methods that change a balance or a hold, so no caller can change money
 * and forget it. The engine names the position of the entry it applies with {@link #at}.</p>
 *
 * <p>Node-local: never in a snapshot, never read by a decision. A member that restored a snapshot does not know when
 * its accounts last changed ({@link #UNKNOWN}); each counts as changed at the first ledger page this member serves
 * ({@link #settleUnknown}). That is later than the snapshot and so later than the change itself: a reader can be told to read a
 * user again for nothing, and is never told that a changed user did not change.</p>
 */
public final class LedgerChanges {

    /** No entry this member applied has changed the account. A log entry's position is always above it. */
    public static final long UNKNOWN = 0L;

    private static final int PAGE_BITS = 12;
    private static final int PAGE = 1 << PAGE_BITS;

    private long[][] pages = new long[16][];
    private int slots;
    /** The entry being applied. */
    private long position = UNKNOWN;
    private long ledgerChangedAt = UNKNOWN;
    /** What {@link #UNKNOWN} reads as. */
    private long unknownAs = UNKNOWN;

    /** A new account's slot, in creation order from 0. */
    int newSlot() {
        final int page = slots >>> PAGE_BITS;
        if (page == pages.length) {
            pages = Arrays.copyOf(pages, 2 * page); // the references to the pages, not the pages
        }
        if (pages[page] == null) {
            pages[page] = new long[PAGE];
        }
        return slots++;
    }

    /** The entry at {@code logPosition} is being applied from here on. */
    public void at(final long logPosition) {
        position = logPosition;
    }

    /** The account in {@code slot} changed in the entry being applied. */
    void mark(final int slot) {
        pages[slot >>> PAGE_BITS][slot & (PAGE - 1)] = position;
        ledgerChangedAt = position;
    }

    /** The account in {@code slot} was read from a snapshot: when it last changed is not known here. */
    void forget(final int slot) {
        pages[slot >>> PAGE_BITS][slot & (PAGE - 1)] = UNKNOWN;
        ledgerChangedAt = UNKNOWN;
        unknownAs = UNKNOWN;
    }

    /** From the first ledger page on, an unknown change counts as made at the entry of that page. */
    public void settleUnknown() {
        if (unknownAs == UNKNOWN) {
            unknownAs = position;
        }
    }

    /** The position of the entry that last changed the account in {@code slot}. */
    public long changedAt(final int slot) {
        final long at = pages[slot >>> PAGE_BITS][slot & (PAGE - 1)];
        return at == UNKNOWN ? unknownAs : at;
    }

    /** The position of the entry that last changed any account. */
    public long ledgerChangedAt() {
        return ledgerChangedAt == UNKNOWN ? unknownAs : ledgerChangedAt;
    }
}
