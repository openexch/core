// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

/** userId -> a positive count; a user whose count reaches zero has no row. Service thread only. */
final class UserCounts {

    private static final int USER = 0;
    private static final int COUNT = 1;

    private final KeyHash hash;
    private final Rows rows = new Rows(1);
    private final RowIndex index;

    UserCounts(final int step, final KeyHash hash) {
        this.hash = hash;
        index = new RowIndex(step) {
            @Override
            boolean matches(final int row, final long a, final long b, final long c) {
                return rows.get(row, USER) == a;
            }
        };
    }

    int get(final long userId) {
        final int row = index.find(hash.hash(userId), userId, 0L, 0L);
        return row == 0 ? 0 : (int) rows.get(row, COUNT);
    }

    void increment(final long userId) {
        final int h = hash.hash(userId);
        final int row = index.find(h, userId, 0L, 0L);
        if (row != 0) {
            rows.set(row, COUNT, rows.get(row, COUNT) + 1);
            return;
        }
        final int added = rows.alloc();
        rows.set(added, USER, userId);
        rows.set(added, COUNT, 1L);
        index.insert(added, h);
    }

    void decrement(final long userId) {
        final int h = hash.hash(userId);
        final int row = index.find(h, userId, 0L, 0L);
        if (row == 0) {
            return;
        }
        final long left = rows.get(row, COUNT) - 1;
        if (left > 0) {
            rows.set(row, COUNT, left);
        } else {
            index.remove(row, h);
            rows.free(row);
        }
    }

    /** Rows moved by the last insert of a user (test hook). */
    int lastMoves() {
        return index.lastMoves();
    }
}
