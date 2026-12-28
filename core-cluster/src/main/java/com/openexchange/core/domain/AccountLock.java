// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * What an operator blocked on one account: the last SetAccountLock (79) that changed it. An account that was never locked has
 * none; an unlocked one keeps its record, because the version must go on counting.
 *
 * @param version       how many times the lock of the account was changed; a uint32 on the wire, from 1
 * @param requestIdHigh the request that made this state; its repeat changes nothing
 * @param withdrawals   withdrawals are refused
 * @param newOrders     creates and amends are refused
 * @param reason        the wire's AccountLockReason: {@link #REASON_NONE} exactly when nothing is blocked
 */
public record AccountLock(long version, long requestIdHigh, long requestIdLow, boolean withdrawals, boolean newOrders, int reason) {

    public static final int REASON_NONE = 0;
    /** UNSETTLED_DEBT 1, SUSPECTED_ABUSE 2, OPERATOR 3. */
    public static final int REASON_MAX = 3;

    /** Can a command with these raw values be a lock? A flag is 0 or 1, and a reason stands exactly beside a block. */
    public static boolean valid(final long requestIdHigh, final long requestIdLow, final int withdrawals, final int newOrders,
                                final int reason) {
        return (requestIdHigh != 0 || requestIdLow != 0)
                && (withdrawals == 0 || withdrawals == 1) && (newOrders == 0 || newOrders == 1)
                && reason >= REASON_NONE && reason <= REASON_MAX
                && (reason != REASON_NONE) == (withdrawals + newOrders != 0);
    }

    public boolean locked() {
        return withdrawals || newOrders;
    }
}
