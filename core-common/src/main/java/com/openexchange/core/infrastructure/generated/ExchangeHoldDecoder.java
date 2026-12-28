/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN: HOLD closes the exchange for every command that changes a balance, a hold or an order, cancels and deposits included; trades of commands sent before it are still booked. LIFT ends it and leaves the global gate SUSPENDED with ADMIN, so orders need an OPEN. Deadlines stand still while it lasts. Reply ORIGIN AdminAck{refTemplateId 87}: a repeat is DUPLICATE; another id, or the id of a hold that was lifted, is REJECTED.
 */
@SuppressWarnings("all")
public final class ExchangeHoldDecoder
{
    public static final int BLOCK_LENGTH = 73;
    public static final int TEMPLATE_ID = 87;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ExchangeHoldDecoder parentMessage = this;
    private DirectBuffer buffer;
    private int offset;
    private int limit;
    int actingBlockLength;
    int actingVersion;

    public int sbeBlockLength()
    {
        return BLOCK_LENGTH;
    }

    public int sbeTemplateId()
    {
        return TEMPLATE_ID;
    }

    public int sbeSchemaId()
    {
        return SCHEMA_ID;
    }

    public int sbeSchemaVersion()
    {
        return SCHEMA_VERSION;
    }

    public String sbeSemanticType()
    {
        return "";
    }

    public DirectBuffer buffer()
    {
        return buffer;
    }

    public int offset()
    {
        return offset;
    }

    public ExchangeHoldDecoder wrap(
        final DirectBuffer buffer,
        final int offset,
        final int actingBlockLength,
        final int actingVersion)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        this.actingBlockLength = actingBlockLength;
        this.actingVersion = actingVersion;
        limit(offset + actingBlockLength);

        return this;
    }

    public ExchangeHoldDecoder wrapAndApplyHeader(
        final DirectBuffer buffer,
        final int offset,
        final MessageHeaderDecoder headerDecoder)
    {
        headerDecoder.wrap(buffer, offset);

        final int templateId = headerDecoder.templateId();
        if (TEMPLATE_ID != templateId)
        {
            throw new IllegalStateException("Invalid TEMPLATE_ID: " + templateId);
        }

        return wrap(
            buffer,
            offset + MessageHeaderDecoder.ENCODED_LENGTH,
            headerDecoder.blockLength(),
            headerDecoder.version());
    }

    public ExchangeHoldDecoder sbeRewind()
    {
        return wrap(buffer, offset, actingBlockLength, actingVersion);
    }

    public int sbeDecodedLength()
    {
        final int currentLimit = limit();
        sbeSkip();
        final int decodedLength = encodedLength();
        limit(currentLimit);

        return decodedLength;
    }

    public int actingVersion()
    {
        return actingVersion;
    }

    public int encodedLength()
    {
        return limit - offset;
    }

    public int limit()
    {
        return limit;
    }

    public void limit(final int limit)
    {
        this.limit = limit;
    }

    public static int correlationIdId()
    {
        return 1;
    }

    public static int correlationIdSinceVersion()
    {
        return 0;
    }

    public static int correlationIdEncodingOffset()
    {
        return 0;
    }

    public static int correlationIdEncodingLength()
    {
        return 8;
    }

    public static String correlationIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long correlationIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long correlationIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long correlationIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long correlationId()
    {
        return buffer.getLong(offset + 0, BYTE_ORDER);
    }


    public static int actionId()
    {
        return 2;
    }

    public static int actionSinceVersion()
    {
        return 15;
    }

    public static int actionEncodingOffset()
    {
        return 8;
    }

    public static int actionEncodingLength()
    {
        return 1;
    }

    public static String actionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short actionRaw()
    {
        if (parentMessage.actingVersion < 15)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 8) & 0xFF));
    }

    public ExchangeHoldAction action()
    {
        if (parentMessage.actingVersion < 15)
        {
            return ExchangeHoldAction.NULL_VAL;
        }

        return ExchangeHoldAction.get(((short)(buffer.getByte(offset + 8) & 0xFF)));
    }


    public static int restoreIdId()
    {
        return 3;
    }

    public static int restoreIdSinceVersion()
    {
        return 15;
    }

    public static int restoreIdEncodingOffset()
    {
        return 9;
    }

    public static int restoreIdEncodingLength()
    {
        return 64;
    }

    public static String restoreIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static byte restoreIdNullValue()
    {
        return (byte)0;
    }

    public static byte restoreIdMinValue()
    {
        return (byte)32;
    }

    public static byte restoreIdMaxValue()
    {
        return (byte)126;
    }

    public static int restoreIdLength()
    {
        return 64;
    }


    public byte restoreId(final int index)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        if (parentMessage.actingVersion < 15)
        {
            return (byte)0;
        }

        final int pos = offset + 9 + (index * 1);

        return buffer.getByte(pos);
    }


    public static String restoreIdCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public int getRestoreId(final byte[] dst, final int dstOffset)
    {
        final int length = 64;
        if (dstOffset < 0 || dstOffset > (dst.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + dstOffset);
        }

        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        buffer.getBytes(offset + 9, dst, dstOffset, length);

        return length;
    }

    public String restoreId()
    {
        if (parentMessage.actingVersion < 15)
        {
            return "";
        }

        final byte[] dst = new byte[64];
        buffer.getBytes(offset + 9, dst, 0, 64);

        int end = 0;
        for (; end < 64 && dst[end] != 0; ++end);

        return new String(dst, 0, end, java.nio.charset.StandardCharsets.US_ASCII);
    }


    public int getRestoreId(final Appendable value)
    {
        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        for (int i = 0; i < 64; ++i)
        {
            final int c = buffer.getByte(offset + 9 + i) & 0xFF;
            if (c == 0)
            {
                return i;
            }

            try
            {
                value.append(c > 127 ? '?' : (char)c);
            }
            catch (final java.io.IOException ex)
            {
                throw new java.io.UncheckedIOException(ex);
            }
        }

        return 64;
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final ExchangeHoldDecoder decoder = new ExchangeHoldDecoder();
        decoder.wrap(buffer, offset, actingBlockLength, actingVersion);

        return decoder.appendTo(new StringBuilder()).toString();
    }

    public StringBuilder appendTo(final StringBuilder builder)
    {
        if (null == buffer)
        {
            return builder;
        }

        final int originalLimit = limit();
        limit(offset + actingBlockLength);
        builder.append("[ExchangeHold](sbeTemplateId=");
        builder.append(TEMPLATE_ID);
        builder.append("|sbeSchemaId=");
        builder.append(SCHEMA_ID);
        builder.append("|sbeSchemaVersion=");
        if (parentMessage.actingVersion != SCHEMA_VERSION)
        {
            builder.append(parentMessage.actingVersion);
            builder.append('/');
        }
        builder.append(SCHEMA_VERSION);
        builder.append("|sbeBlockLength=");
        if (actingBlockLength != BLOCK_LENGTH)
        {
            builder.append(actingBlockLength);
            builder.append('/');
        }
        builder.append(BLOCK_LENGTH);
        builder.append("):");
        builder.append("correlationId=");
        builder.append(this.correlationId());
        builder.append('|');
        builder.append("action=");
        builder.append(this.action());
        builder.append('|');
        builder.append("restoreId=");
        for (int i = 0; i < restoreIdLength() && this.restoreId(i) > 0; i++)
        {
            builder.append((char)this.restoreId(i));
        }

        limit(originalLimit);

        return builder;
    }
    
    public ExchangeHoldDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
