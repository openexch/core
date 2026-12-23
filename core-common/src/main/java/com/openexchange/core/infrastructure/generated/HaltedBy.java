/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum HaltedBy
{
    NONE((short)0),

    OPERATOR((short)1),


    /**
     * reserved: no build sends it yet
     */
    AUTOMATIC((short)2),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    HaltedBy(final short value)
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
    public static HaltedBy get(final short value)
    {
        switch (value)
        {
            case 0: return NONE;
            case 1: return OPERATOR;
            case 2: return AUTOMATIC;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
