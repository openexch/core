/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum ReferencePriceRefusal
{
    NONE((short)0),

    UNKNOWN_MARKET((short)1),

    OFF((short)2),

    WRONG_SOURCE((short)3),

    OUT_OF_BAND((short)4),

    AHEAD_OF_TIME((short)5),

    TOO_OLD((short)6),

    NOT_FOLLOWED((short)7),

    NOT_NEWER((short)8),

    STEP_PENDING((short)9),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    ReferencePriceRefusal(final short value)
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
    public static ReferencePriceRefusal get(final short value)
    {
        switch (value)
        {
            case 0: return NONE;
            case 1: return UNKNOWN_MARKET;
            case 2: return OFF;
            case 3: return WRONG_SOURCE;
            case 4: return OUT_OF_BAND;
            case 5: return AHEAD_OF_TIME;
            case 6: return TOO_OLD;
            case 7: return NOT_FOLLOWED;
            case 8: return NOT_NEWER;
            case 9: return STEP_PENDING;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
