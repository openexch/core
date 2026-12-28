// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

import java.util.ArrayDeque;

/**
 * The free {@link Hold}s of one engine. One pool for all accounts, so that what is kept follows the most holds there were at
 * once and not the most each account ever had. Single engine thread.
 */
public final class HoldPool {

    private final ArrayDeque<Hold> free = new ArrayDeque<>();
    private int most;

    /** How many free holds are kept: maxOpenOrders, because an open order has one hold. More than that are dropped. */
    public void keepAtMost(final int holds) {
        most = holds;
        while (free.size() > most) {
            free.poll();
        }
    }

    public int size() {
        return free.size();
    }

    Hold acquire() {
        final Hold h = free.poll();
        return h != null ? h : new Hold();
    }

    void recycle(final Hold h) {
        if (free.size() < most) {
            free.push(h);
        }
    }
}
