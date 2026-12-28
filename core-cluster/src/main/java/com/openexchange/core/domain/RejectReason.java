// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Outcome of a money mutation. {@link #NONE} means <em>accepted</em> (no rejection); every other
 * value is a reason the command could not be applied. Modeled as an enum (singletons) so the hot
 * path returns an outcome with zero allocation.
 */
public enum RejectReason {
    /** Accepted — no rejection. */
    NONE,
    /** Not enough available balance to hold/withdraw (no overdraft). */
    INSUFFICIENT_FUNDS,
    /** Amount was zero or negative. */
    INVALID_AMOUNT,
    /** Release/settle referenced a hold that does not exist. */
    UNKNOWN_HOLD,
    /**
     * Crediting the account would push {@code available + locked} past {@link Long#MAX_VALUE} for
     * that asset. The alternative is a silent wrap into a negative balance, which is money state
     * corrupted with no exception, no fault event and no log line (assets#18).
     */
    BALANCE_OVERFLOW,
    /** The same requestId was presented again with a different payload. */
    REQUEST_ID_MISMATCH,
    /**
     * A withdrawal while the start check runs, or a deposit while its money part has not passed: nothing was recorded, the
     * client may send it again.
     */
    START_CHECK,
    /**
     * A withdrawal while the core is closed with CORE_BEHIND, or a deposit while the money database is ahead: nothing was
     * recorded.
     */
    CORE_BEHIND,
    /** The exchange is held: nothing was recorded, the client may send it again after the hold. */
    EXCHANGE_HELD,
    /** The exchange is sealed: nothing was recorded, and nothing ever will be. */
    EXCHANGE_SEALED,
    /** The engine remembers as many requests as the limits record allows, the reserve included: nothing was recorded. */
    TOO_MANY_PENDING_REQUESTS,
    /**
     * The first deposit of a new user while the engine holds as many users as the limits record allows: nothing was booked and
     * nothing was recorded, so the sender keeps the money and sends the same request again.
     */
    TOO_MANY_USERS,
    /** A deposit before a limits record names the bounds: nothing was booked and nothing was recorded. */
    LIMITS_MISSING,
    /** A withdrawal of an account whose withdrawals are blocked: nothing was booked and nothing was recorded. */
    ACCOUNT_LOCKED;

    public boolean accepted() {
        return this == NONE;
    }
}
