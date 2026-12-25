/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum ConfigKind
{
    CORE((short)0),

    RISK((short)1),

    BREAKER((short)2),

    GATE((short)3),


    /**
     * v8: the core limits record (CoreLimitsSet 77); marketId 0
     */
    LIMITS((short)4),


    /**
     * v14: the reference price settings of a market (ReferencePriceConfigSet 82)
     */
    REFERENCE((short)5),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    ConfigKind(final short value)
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
    public static ConfigKind get(final short value)
    {
        switch (value)
        {
            case 0: return CORE;
            case 1: return RISK;
            case 2: return BREAKER;
            case 3: return GATE;
            case 4: return LIMITS;
            case 5: return REFERENCE;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
