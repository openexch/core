/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;

@SuppressWarnings("all")
public final class GateReasonsDecoder
{
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final int ENCODED_LENGTH = 4;
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private int offset;
    private DirectBuffer buffer;

    public GateReasonsDecoder wrap(final DirectBuffer buffer, final int offset)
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
        return 0 == buffer.getInt(offset);
    }

    public long getRaw()
    {
        return (buffer.getInt(offset, BYTE_ORDER) & 0xFFFF_FFFFL);
    }

    public boolean admin()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 0));
    }

    public static boolean admin(final int value)
    {
        return 0 != (value & (1 << 0));
    }

    public boolean retentionBudget()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 1));
    }

    public static boolean retentionBudget(final int value)
    {
        return 0 != (value & (1 << 1));
    }

    public boolean bridgeHalt()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 2));
    }

    public static boolean bridgeHalt(final int value)
    {
        return 0 != (value & (1 << 2));
    }

    public boolean recovery()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 3));
    }

    public static boolean recovery(final int value)
    {
        return 0 != (value & (1 << 3));
    }

    public boolean meCapacity()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 4));
    }

    public static boolean meCapacity(final int value)
    {
        return 0 != (value & (1 << 4));
    }

    public boolean genesis()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 5));
    }

    public static boolean genesis(final int value)
    {
        return 0 != (value & (1 << 5));
    }

    public boolean applyFault()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 6));
    }

    public static boolean applyFault(final int value)
    {
        return 0 != (value & (1 << 6));
    }

    public boolean meLegLive()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 7));
    }

    public static boolean meLegLive(final int value)
    {
        return 0 != (value & (1 << 7));
    }

    public boolean meBehavior()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 8));
    }

    public static boolean meBehavior(final int value)
    {
        return 0 != (value & (1 << 8));
    }

    public boolean startCheck()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 9));
    }

    public static boolean startCheck(final int value)
    {
        return 0 != (value & (1 << 9));
    }

    public boolean coreBehind()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 10));
    }

    public static boolean coreBehind(final int value)
    {
        return 0 != (value & (1 << 10));
    }

    public boolean matchBehind()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 11));
    }

    public static boolean matchBehind(final int value)
    {
        return 0 != (value & (1 << 11));
    }

    public boolean bookPending()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 12));
    }

    public static boolean bookPending(final int value)
    {
        return 0 != (value & (1 << 12));
    }

    public boolean noMatching()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 13));
    }

    public static boolean noMatching(final int value)
    {
        return 0 != (value & (1 << 13));
    }

    public boolean exchangeHeld()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 14));
    }

    public static boolean exchangeHeld(final int value)
    {
        return 0 != (value & (1 << 14));
    }

    public boolean exchangeSealed()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 15));
    }

    public static boolean exchangeSealed(final int value)
    {
        return 0 != (value & (1 << 15));
    }

    public boolean cancelsOnly()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 16));
    }

    public static boolean cancelsOnly(final int value)
    {
        return 0 != (value & (1 << 16));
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
        if (admin())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("admin");
            atLeastOne = true;
        }
        if (retentionBudget())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("retentionBudget");
            atLeastOne = true;
        }
        if (bridgeHalt())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("bridgeHalt");
            atLeastOne = true;
        }
        if (recovery())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("recovery");
            atLeastOne = true;
        }
        if (meCapacity())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("meCapacity");
            atLeastOne = true;
        }
        if (genesis())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("genesis");
            atLeastOne = true;
        }
        if (applyFault())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("applyFault");
            atLeastOne = true;
        }
        if (meLegLive())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("meLegLive");
            atLeastOne = true;
        }
        if (meBehavior())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("meBehavior");
            atLeastOne = true;
        }
        if (startCheck())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("startCheck");
            atLeastOne = true;
        }
        if (coreBehind())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("coreBehind");
            atLeastOne = true;
        }
        if (matchBehind())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("matchBehind");
            atLeastOne = true;
        }
        if (bookPending())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("bookPending");
            atLeastOne = true;
        }
        if (noMatching())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("noMatching");
            atLeastOne = true;
        }
        if (exchangeHeld())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("exchangeHeld");
            atLeastOne = true;
        }
        if (exchangeSealed())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("exchangeSealed");
            atLeastOne = true;
        }
        if (cancelsOnly())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("cancelsOnly");
            atLeastOne = true;
        }
        builder.append('}');

        return builder;
    }
}
