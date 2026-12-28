/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum StartCheckPart
{
    MATCH((short)0),

    MONEY((short)1),


    /**
     * v15: nobody answers it, only a StartCheckPass passes it, after the other parts
     */
    OPERATOR((short)2),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    StartCheckPart(final short value)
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
    public static StartCheckPart get(final short value)
    {
        switch (value)
        {
            case 0: return MATCH;
            case 1: return MONEY;
            case 2: return OPERATOR;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
