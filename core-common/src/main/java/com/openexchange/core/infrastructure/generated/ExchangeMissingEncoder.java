/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;

@SuppressWarnings("all")
public final class ExchangeMissingEncoder
{
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final int ENCODED_LENGTH = 4;
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private int offset;
    private MutableDirectBuffer buffer;

    public ExchangeMissingEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;

        return this;
    }

    public MutableDirectBuffer buffer()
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

    public ExchangeMissingEncoder clear()
    {
        buffer.putInt(offset, (int)0L, BYTE_ORDER);
        return this;
    }
    /**
     * a trading command or an orphan cancel has no answer
     *
     * @param value true if commands is set or false if not.
     * @return this for a fluent API.
     */

    public ExchangeMissingEncoder commands(final boolean value)
    {
        int bits = buffer.getInt(offset, BYTE_ORDER);
        bits = value ? bits | (1 << 0) : bits & ~(1 << 0);
        buffer.putInt(offset, bits, BYTE_ORDER);
        return this;
    }

    public static int commands(final int bits, final boolean value)
    {
        return value ? bits | (1 << 0) : bits & ~(1 << 0);
    }
    /**
     * a release has no confirmation, so more trades of an answered command may come
     *
     * @param value true if releases is set or false if not.
     * @return this for a fluent API.
     */

    public ExchangeMissingEncoder releases(final boolean value)
    {
        int bits = buffer.getInt(offset, BYTE_ORDER);
        bits = value ? bits | (1 << 1) : bits & ~(1 << 1);
        buffer.putInt(offset, bits, BYTE_ORDER);
        return this;
    }

    public static int releases(final int bits, final boolean value)
    {
        return value ? bits | (1 << 1) : bits & ~(1 << 1);
    }
    /**
     * a start check is open, or the match engine reported journal entries the core has not read (HaltState.unreadHead)
     *
     * @param value true if startCheck is set or false if not.
     * @return this for a fluent API.
     */

    public ExchangeMissingEncoder startCheck(final boolean value)
    {
        int bits = buffer.getInt(offset, BYTE_ORDER);
        bits = value ? bits | (1 << 2) : bits & ~(1 << 2);
        buffer.putInt(offset, bits, BYTE_ORDER);
        return this;
    }

    public static int startCheck(final int bits, final boolean value)
    {
        return value ? bits | (1 << 2) : bits & ~(1 << 2);
    }
    /**
     * the core lost a part of its log
     *
     * @param value true if coreBehind is set or false if not.
     * @return this for a fluent API.
     */

    public ExchangeMissingEncoder coreBehind(final boolean value)
    {
        int bits = buffer.getInt(offset, BYTE_ORDER);
        bits = value ? bits | (1 << 3) : bits & ~(1 << 3);
        buffer.putInt(offset, bits, BYTE_ORDER);
        return this;
    }

    public static int coreBehind(final int bits, final boolean value)
    {
        return value ? bits | (1 << 3) : bits & ~(1 << 3);
    }
    /**
     * the feed is latched or has an open gap
     *
     * @param value true if feedHalted is set or false if not.
     * @return this for a fluent API.
     */

    public ExchangeMissingEncoder feedHalted(final boolean value)
    {
        int bits = buffer.getInt(offset, BYTE_ORDER);
        bits = value ? bits | (1 << 4) : bits & ~(1 << 4);
        buffer.putInt(offset, bits, BYTE_ORDER);
        return this;
    }

    public static int feedHalted(final int bits, final boolean value)
    {
        return value ? bits | (1 << 4) : bits & ~(1 << 4);
    }
    /**
     * the money journal is not written
     *
     * @param value true if moneyJournalOff is set or false if not.
     * @return this for a fluent API.
     */

    public ExchangeMissingEncoder moneyJournalOff(final boolean value)
    {
        int bits = buffer.getInt(offset, BYTE_ORDER);
        bits = value ? bits | (1 << 5) : bits & ~(1 << 5);
        buffer.putInt(offset, bits, BYTE_ORDER);
        return this;
    }

    public static int moneyJournalOff(final int bits, final boolean value)
    {
        return value ? bits | (1 << 5) : bits & ~(1 << 5);
    }
}
