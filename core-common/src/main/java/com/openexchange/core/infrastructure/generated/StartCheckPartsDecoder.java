/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;

@SuppressWarnings("all")
public final class StartCheckPartsDecoder
{
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final int ENCODED_LENGTH = 1;
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private int offset;
    private DirectBuffer buffer;

    public StartCheckPartsDecoder wrap(final DirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;

        return this;
    }

    public DirectBuffer buffer()
    {
        return buffer;
    }

    public int offset()
    {
        return offset;
    }

    public int encodedLength()
    {
        return ENCODED_LENGTH;
    }

    public int sbeSchemaId()
    {
        return SCHEMA_ID;
    }

    public int sbeSchemaVersion()
    {
        return SCHEMA_VERSION;
    }

    public boolean isEmpty()
    {
        return 0 == buffer.getByte(offset);
    }

    public short getRaw()
    {
        return ((short)(buffer.getByte(offset) & 0xFF));
    }

    public boolean match()
    {
        return 0 != (buffer.getByte(offset) & (1 << 0));
    }

    public static boolean match(final byte value)
    {
        return 0 != (value & (1 << 0));
    }

    public boolean money()
    {
        return 0 != (buffer.getByte(offset) & (1 << 1));
    }

    public static boolean money(final byte value)
    {
        return 0 != (value & (1 << 1));
    }
    /**
     * v15: set as long as a check is open. For a moment also at the leader change of a running core, which closes its own check: a person is asked only when it is the one part left
     *
     * @return true if operatorPass set or false if not.
     */

    public boolean operatorPass()
    {
        return 0 != (buffer.getByte(offset) & (1 << 2));
    }

    public static boolean operatorPass(final byte value)
    {
        return 0 != (value & (1 << 2));
    }

    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        return appendTo(new StringBuilder()).toString();
    }

    public StringBuilder appendTo(final StringBuilder builder)
    {
        builder.append('{');
        boolean atLeastOne = false;
        if (match())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("match");
            atLeastOne = true;
        }
        if (money())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("money");
            atLeastOne = true;
        }
        if (operatorPass())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("operatorPass");
            atLeastOne = true;
        }
        builder.append('}');

        return builder;
    }
}
