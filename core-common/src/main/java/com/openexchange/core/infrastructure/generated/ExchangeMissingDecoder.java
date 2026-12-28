/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;

@SuppressWarnings("all")
public final class ExchangeMissingDecoder
{
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final int ENCODED_LENGTH = 4;
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private int offset;
    private DirectBuffer buffer;

    public ExchangeMissingDecoder wrap(final DirectBuffer buffer, final int offset)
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
    /**
     * a trading command or an orphan cancel has no answer
     *
     * @return true if commands set or false if not.
     */

    public boolean commands()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 0));
    }

    public static boolean commands(final int value)
    {
        return 0 != (value & (1 << 0));
    }
    /**
     * a release has no confirmation, so more trades of an answered command may come
     *
     * @return true if releases set or false if not.
     */

    public boolean releases()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 1));
    }

    public static boolean releases(final int value)
    {
        return 0 != (value & (1 << 1));
    }
    /**
     * a start check is open, or the match engine reported journal entries the core has not read (HaltState.unreadHead)
     *
     * @return true if startCheck set or false if not.
     */

    public boolean startCheck()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 2));
    }

    public static boolean startCheck(final int value)
    {
        return 0 != (value & (1 << 2));
    }
    /**
     * the core lost a part of its log
     *
     * @return true if coreBehind set or false if not.
     */

    public boolean coreBehind()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 3));
    }

    public static boolean coreBehind(final int value)
    {
        return 0 != (value & (1 << 3));
    }
    /**
     * the feed is latched or has an open gap
     *
     * @return true if feedHalted set or false if not.
     */

    public boolean feedHalted()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 4));
    }

    public static boolean feedHalted(final int value)
    {
        return 0 != (value & (1 << 4));
    }
    /**
     * the money journal is not written
     *
     * @return true if moneyJournalOff set or false if not.
     */

    public boolean moneyJournalOff()
    {
        return 0 != (buffer.getInt(offset, BYTE_ORDER) & (1 << 5));
    }

    public static boolean moneyJournalOff(final int value)
    {
        return 0 != (value & (1 << 5));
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
        if (commands())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("commands");
            atLeastOne = true;
        }
        if (releases())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("releases");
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
        if (feedHalted())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("feedHalted");
            atLeastOne = true;
        }
        if (moneyJournalOff())
        {
            if (atLeastOne)
            {
                builder.append(',');
            }
            builder.append("moneyJournalOff");
            atLeastOne = true;
        }
        builder.append('}');

        return builder;
    }
}
