// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.domain.Account;

import java.util.function.Consumer;

/**
 * userId -> account. An account is added once and never removed. Grows a page and a few rows at a time ({@link RowIndex}),
 * so no command pays for a rebuild of the table. Service thread only.
 */
public final class AccountTable {

    private final KeyHash hash = KeyHash.PROCESS;
    /** Row 1 up, in the order the accounts were added. */
    private final RefPages<Account> rows = new RefPages<>();
    private int size;
    private final RowIndex index = new RowIndex(RowIndex.STEP) {
        @Override
        boolean matches(final int row, final long a, final long b, final long c) {
            return rows.get(row).userId() == a;
        }
    };

    /** The account of {@code userId}, or null. */
    public Account get(final long userId) {
        final int row = index.find(hash.hash(userId), userId, 0L, 0L);
        return row == 0 ? null : rows.get(row);
    }

    /** Add an account whose user has none. */
    public void add(final Account a) {
        rows.set(++size, a);
        index.insert(size, hash.hash(a.userId()));
    }

    public int size() {
        return size;
    }

    /** Every account, in the order they were added: that is history, not state. */
    public void forEach(final Consumer<Account> visitor) {
        for (int row = 1; row <= size; row++) {
            visitor.accept(rows.get(row));
        }
    }
}
