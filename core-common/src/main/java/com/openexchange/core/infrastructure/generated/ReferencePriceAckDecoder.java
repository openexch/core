/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ORIGIN reply to ReferencePrices, to the sender only. accepted + refused = the entries of the frame. firstRefusedMarketId and firstReason name the first refused entry, 0 and NONE when none was.
 */
@SuppressWarnings("all")
public final class ReferencePriceAckDecoder
{
    public static final int BLOCK_LENGTH = 21;
    public static final int TEMPLATE_ID = 119;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 14;
    public static final String SEMANTIC_VERSION = "0.14";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ReferencePriceAckDecoder parentMessage = this;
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

    public ReferencePriceAckDecoder wrap(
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

    public ReferencePriceAckDecoder wrapAndApplyHeader(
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

    public ReferencePriceAckDecoder sbeRewind()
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


    public static int acceptedId()
    {
        return 2;
    }

    public static int acceptedSinceVersion()
    {
        return 0;
    }

    public static int acceptedEncodingOffset()
    {
        return 8;
    }

    public static int acceptedEncodingLength()
    {
        return 4;
    }

    public static String acceptedMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int acceptedNullValue()
    {
        return -2147483648;
    }

    public static int acceptedMinValue()
    {
        return -2147483647;
    }

    public static int acceptedMaxValue()
    {
        return 2147483647;
    }

    public int accepted()
    {
        return buffer.getInt(offset + 8, BYTE_ORDER);
    }


    public static int refusedId()
    {
        return 3;
    }

    public static int refusedSinceVersion()
    {
        return 0;
    }

    public static int refusedEncodingOffset()
    {
        return 12;
    }

    public static int refusedEncodingLength()
    {
        return 4;
    }

    public static String refusedMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int refusedNullValue()
    {
        return -2147483648;
    }

    public static int refusedMinValue()
    {
        return -2147483647;
    }

    public static int refusedMaxValue()
    {
        return 2147483647;
    }

    public int refused()
    {
        return buffer.getInt(offset + 12, BYTE_ORDER);
    }


    public static int firstRefusedMarketIdId()
    {
        return 4;
    }

    public static int firstRefusedMarketIdSinceVersion()
    {
        return 0;
    }

    public static int firstRefusedMarketIdEncodingOffset()
    {
        return 16;
    }

    public static int firstRefusedMarketIdEncodingLength()
    {
        return 4;
    }

    public static String firstRefusedMarketIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int firstRefusedMarketIdNullValue()
    {
        return -2147483648;
    }

    public static int firstRefusedMarketIdMinValue()
    {
        return -2147483647;
    }

    public static int firstRefusedMarketIdMaxValue()
    {
        return 2147483647;
    }

    public int firstRefusedMarketId()
    {
        return buffer.getInt(offset + 16, BYTE_ORDER);
    }


    public static int firstReasonId()
    {
        return 5;
    }

    public static int firstReasonSinceVersion()
    {
        return 14;
    }

    public static int firstReasonEncodingOffset()
    {
        return 20;
    }

    public static int firstReasonEncodingLength()
    {
        return 1;
    }

    public static String firstReasonMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short firstReasonRaw()
    {
        if (parentMessage.actingVersion < 14)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 20) & 0xFF));
    }

    public ReferencePriceRefusal firstReason()
    {
        if (parentMessage.actingVersion < 14)
        {
            return ReferencePriceRefusal.NULL_VAL;
        }

        return ReferencePriceRefusal.get(((short)(buffer.getByte(offset + 20) & 0xFF)));
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final ReferencePriceAckDecoder decoder = new ReferencePriceAckDecoder();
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
        builder.append("[ReferencePriceAck](sbeTemplateId=");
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
        builder.append("accepted=");
        builder.append(this.accepted());
        builder.append('|');
        builder.append("refused=");
        builder.append(this.refused());
        builder.append('|');
        builder.append("firstRefusedMarketId=");
        builder.append(this.firstRefusedMarketId());
        builder.append('|');
        builder.append("firstReason=");
        builder.append(this.firstReason());

        limit(originalLimit);

        return builder;
    }
    
    public ReferencePriceAckDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
