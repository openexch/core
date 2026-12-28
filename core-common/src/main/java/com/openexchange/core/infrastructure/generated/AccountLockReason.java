/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;


/**
 * why an account is locked
 */
@SuppressWarnings("all")
public enum AccountLockReason
{

    /**
     * exactly when nothing is blocked
     */
    NONE((short)0),


    /**
     * the customer owes the exchange
     */
    UNSETTLED_DEBT((short)1),

    SUSPECTED_ABUSE((short)2),


    /**
     * any other decision of a person
     */
    OPERATOR((short)3),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    AccountLockReason(final short value)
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
    public static AccountLockReason get(final short value)
    {
        switch (value)
        {
            case 0: return NONE;
            case 1: return UNSETTLED_DEBT;
            case 2: return SUSPECTED_ABUSE;
            case 3: return OPERATOR;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
