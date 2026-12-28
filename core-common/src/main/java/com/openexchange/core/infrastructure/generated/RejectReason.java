/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum RejectReason
{
    NONE((short)0),

    INSUFFICIENT_FUNDS((short)1),

    INVALID_AMOUNT((short)2),

    UNKNOWN_HOLD((short)3),

    BALANCE_OVERFLOW((short)4),

    REQUEST_ID_MISMATCH((short)5),


    /**
     * v14: a withdrawal while the start check runs; nothing was recorded for the requestId, send it again
     */
    START_CHECK((short)6),


    /**
     * v14: a withdrawal while the core is closed with CORE_BEHIND; nothing was recorded for the requestId. A repeat of an accepted withdrawal is still answered as its duplicate
     */
    CORE_BEHIND((short)7),


    /**
     * v15: a deposit or a withdrawal while the exchange is held (gate reason EXCHANGE_HELD); nothing was recorded for the requestId, send it again after the hold. A repeat of an accepted one is still answered as its duplicate
     */
    EXCHANGE_HELD((short)9),


    /**
     * v15: a deposit or a withdrawal of a sealed exchange; nothing was recorded for the requestId and nothing ever will be. FINAL: do not send it here again. A repeat of an accepted one is still answered as its duplicate
     */
    EXCHANGE_SEALED((short)10),


    /**
     * v15: a deposit or a withdrawal with a requestId while the engine remembers as many requests as the limits record allows, the reserve included; nothing was recorded, send it again later
     */
    TOO_MANY_PENDING_REQUESTS((short)8),


    /**
     * v15: the first deposit of a new user while the engine holds as many users as the limits record allows (maxUsers). Nothing was booked and nothing was recorded: the money stays with the sender of the request (treasury or custody), which must hold it and send the same request again once the limit is raised. No request of an existing user gets it
     */
    TOO_MANY_USERS((short)11),


    /**
     * v15: any deposit before a CoreLimitsSet named maxRememberedRequests, maxUsers and maxOpenOrders. Nothing was booked and nothing was recorded: record the limits, then send the same request again
     */
    LIMITS_MISSING((short)12),


    /**
     * v15: a withdrawal of an account whose withdrawals are blocked (SetAccountLock 79). Nothing was booked and nothing was recorded for the requestId; the same request works once the lock is gone. A repeat of an accepted withdrawal is still answered as its duplicate
     */
    ACCOUNT_LOCKED((short)13),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    RejectReason(final short value)
    {
        this.value = value;
    }

    /**
     * The raw encoded value in the Java type representation.
     *
     * @return the raw value encoded.
     */
    public short value()
    {
        return value;
    }

    /**
     * Lookup the enum value representing the value.
     *
     * @param value encoded to be looked up.
     * @return the enum value representing the value.
     */
    public static RejectReason get(final short value)
    {
        switch (value)
        {
            case 0: return NONE;
            case 1: return INSUFFICIENT_FUNDS;
            case 2: return INVALID_AMOUNT;
            case 3: return UNKNOWN_HOLD;
            case 4: return BALANCE_OVERFLOW;
            case 5: return REQUEST_ID_MISMATCH;
            case 6: return START_CHECK;
            case 7: return CORE_BEHIND;
            case 9: return EXCHANGE_HELD;
            case 10: return EXCHANGE_SEALED;
            case 8: return TOO_MANY_PENDING_REQUESTS;
            case 11: return TOO_MANY_USERS;
            case 12: return LIMITS_MISSING;
            case 13: return ACCOUNT_LOCKED;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
