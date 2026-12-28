/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum CoreBehindCause
{
    NONE((short)0),


    /**
     * an outcome, terminal or trade for an order id this core does not know, in a skipped range or at or above its next id
     */
    UNKNOWN_ORDER((short)1),


    /**
     * an outcome for a known order with a higher attempt than this core has sent, or with its last attempt and another kind, or a trade on a leg of a known order that no command of this core can have made
     */
    NEWER_ATTEMPT((short)2),


    /**
     * the money database holds entries from before the check that this core does not have
     */
    MONEY_AHEAD((short)3),


    /**
     * a MeMarketAdded for a market this core does not have, or has with another row, while a start check was open
     */
    UNKNOWN_MARKET((short)4),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    CoreBehindCause(final short value)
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
    public static CoreBehindCause get(final short value)
    {
        switch (value)
        {
            case 0: return NONE;
            case 1: return UNKNOWN_ORDER;
            case 2: return NEWER_ATTEMPT;
            case 3: return MONEY_AHEAD;
            case 4: return UNKNOWN_MARKET;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
