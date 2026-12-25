/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN: the reference price settings of one market, monotonic configVersion as RiskConfigSet. After a genesis every market is OFF. mode OFF switches it off at once and needs no price service. In mode RECORD: sourceId above 0, maxAgeUs 1000000 to 300000000, stepBps 1 to 10000, stepConfirm 1 to 100, maxSkewUs 0 to 60000000. collarBps, required, haltBps and haltTrades have no rule in this build and must be 0. Anything else is REJECTED reason INVALID. A change of sourceId or mode clears the stored price. Reply ORIGIN AdminAck{refTemplateId 82} and BROADCAST ConfigApplied{REFERENCE, marketId}.
 */
@SuppressWarnings("all")
public final class ReferencePriceConfigSetDecoder
{
    public static final int BLOCK_LENGTH = 58;
    public static final int TEMPLATE_ID = 82;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 14;
    public static final String SEMANTIC_VERSION = "0.14";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ReferencePriceConfigSetDecoder parentMessage = this;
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

    public ReferencePriceConfigSetDecoder wrap(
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

    public ReferencePriceConfigSetDecoder wrapAndApplyHeader(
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

    public ReferencePriceConfigSetDecoder sbeRewind()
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


    public static int configVersionId()
    {
        return 2;
    }

    public static int configVersionSinceVersion()
    {
        return 0;
    }

    public static int configVersionEncodingOffset()
    {
        return 8;
    }

    public static int configVersionEncodingLength()
    {
        return 4;
    }

    public static String configVersionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long configVersionNullValue()
    {
        return 4294967295L;
    }

    public static long configVersionMinValue()
    {
        return 0L;
    }

    public static long configVersionMaxValue()
    {
        return 4294967294L;
    }

    public long configVersion()
    {
        return (buffer.getInt(offset + 8, BYTE_ORDER) & 0xFFFF_FFFFL);
    }


    public static int marketIdId()
    {
        return 3;
    }

    public static int marketIdSinceVersion()
    {
        return 0;
    }

    public static int marketIdEncodingOffset()
    {
        return 12;
    }

    public static int marketIdEncodingLength()
    {
        return 4;
    }

    public static String marketIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int marketIdNullValue()
    {
        return -2147483648;
    }

    public static int marketIdMinValue()
    {
        return -2147483647;
    }

    public static int marketIdMaxValue()
    {
        return 2147483647;
    }

    public int marketId()
    {
        return buffer.getInt(offset + 12, BYTE_ORDER);
    }


    public static int modeId()
    {
        return 4;
    }

    public static int modeSinceVersion()
    {
        return 14;
    }

    public static int modeEncodingOffset()
    {
        return 16;
    }

    public static int modeEncodingLength()
    {
        return 1;
    }

    public static String modeMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short modeRaw()
    {
        if (parentMessage.actingVersion < 14)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 16) & 0xFF));
    }

    public ReferenceMode mode()
    {
        if (parentMessage.actingVersion < 14)
        {
            return ReferenceMode.NULL_VAL;
        }

        return ReferenceMode.get(((short)(buffer.getByte(offset + 16) & 0xFF)));
    }


    public static int sourceIdId()
    {
        return 5;
    }

    public static int sourceIdSinceVersion()
    {
        return 0;
    }

    public static int sourceIdEncodingOffset()
    {
        return 17;
    }

    public static int sourceIdEncodingLength()
    {
        return 4;
    }

    public static String sourceIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int sourceIdNullValue()
    {
        return -2147483648;
    }

    public static int sourceIdMinValue()
    {
        return -2147483647;
    }

    public static int sourceIdMaxValue()
    {
        return 2147483647;
    }

    public int sourceId()
    {
        return buffer.getInt(offset + 17, BYTE_ORDER);
    }


    public static int maxAgeUsId()
    {
        return 6;
    }

    public static int maxAgeUsSinceVersion()
    {
        return 0;
    }

    public static int maxAgeUsEncodingOffset()
    {
        return 21;
    }

    public static int maxAgeUsEncodingLength()
    {
        return 8;
    }

    public static String maxAgeUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long maxAgeUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long maxAgeUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long maxAgeUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public long maxAgeUs()
    {
        return buffer.getLong(offset + 21, BYTE_ORDER);
    }


    public static int stepBpsId()
    {
        return 7;
    }

    public static int stepBpsSinceVersion()
    {
        return 0;
    }

    public static int stepBpsEncodingOffset()
    {
        return 29;
    }

    public static int stepBpsEncodingLength()
    {
        return 4;
    }

    public static String stepBpsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int stepBpsNullValue()
    {
        return -2147483648;
    }

    public static int stepBpsMinValue()
    {
        return -2147483647;
    }

    public static int stepBpsMaxValue()
    {
        return 2147483647;
    }

    public int stepBps()
    {
        return buffer.getInt(offset + 29, BYTE_ORDER);
    }


    public static int stepConfirmId()
    {
        return 8;
    }

    public static int stepConfirmSinceVersion()
    {
        return 0;
    }

    public static int stepConfirmEncodingOffset()
    {
        return 33;
    }

    public static int stepConfirmEncodingLength()
    {
        return 4;
    }

    public static String stepConfirmMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int stepConfirmNullValue()
    {
        return -2147483648;
    }

    public static int stepConfirmMinValue()
    {
        return -2147483647;
    }

    public static int stepConfirmMaxValue()
    {
        return 2147483647;
    }

    public int stepConfirm()
    {
        return buffer.getInt(offset + 33, BYTE_ORDER);
    }


    public static int maxSkewUsId()
    {
        return 9;
    }

    public static int maxSkewUsSinceVersion()
    {
        return 0;
    }

    public static int maxSkewUsEncodingOffset()
    {
        return 37;
    }

    public static int maxSkewUsEncodingLength()
    {
        return 8;
    }

    public static String maxSkewUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long maxSkewUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long maxSkewUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long maxSkewUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public long maxSkewUs()
    {
        return buffer.getLong(offset + 37, BYTE_ORDER);
    }


    public static int collarBpsId()
    {
        return 10;
    }

    public static int collarBpsSinceVersion()
    {
        return 0;
    }

    public static int collarBpsEncodingOffset()
    {
        return 45;
    }

    public static int collarBpsEncodingLength()
    {
        return 4;
    }

    public static String collarBpsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int collarBpsNullValue()
    {
        return -2147483648;
    }

    public static int collarBpsMinValue()
    {
        return -2147483647;
    }

    public static int collarBpsMaxValue()
    {
        return 2147483647;
    }

    public int collarBps()
    {
        return buffer.getInt(offset + 45, BYTE_ORDER);
    }


    public static int requiredId()
    {
        return 11;
    }

    public static int requiredSinceVersion()
    {
        return 0;
    }

    public static int requiredEncodingOffset()
    {
        return 49;
    }

    public static int requiredEncodingLength()
    {
        return 1;
    }

    public static String requiredMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short requiredRaw()
    {
        return ((short)(buffer.getByte(offset + 49) & 0xFF));
    }

    public BoolFlag required()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 49) & 0xFF)));
    }


    public static int haltBpsId()
    {
        return 12;
    }

    public static int haltBpsSinceVersion()
    {
        return 0;
    }

    public static int haltBpsEncodingOffset()
    {
        return 50;
    }

    public static int haltBpsEncodingLength()
    {
        return 4;
    }

    public static String haltBpsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int haltBpsNullValue()
    {
        return -2147483648;
    }

    public static int haltBpsMinValue()
    {
        return -2147483647;
    }

    public static int haltBpsMaxValue()
    {
        return 2147483647;
    }

    public int haltBps()
    {
        return buffer.getInt(offset + 50, BYTE_ORDER);
    }


    public static int haltTradesId()
    {
        return 13;
    }

    public static int haltTradesSinceVersion()
    {
        return 0;
    }

    public static int haltTradesEncodingOffset()
    {
        return 54;
    }

    public static int haltTradesEncodingLength()
    {
        return 4;
    }

    public static String haltTradesMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int haltTradesNullValue()
    {
        return -2147483648;
    }

    public static int haltTradesMinValue()
    {
        return -2147483647;
    }

    public static int haltTradesMaxValue()
    {
        return 2147483647;
    }

    public int haltTrades()
    {
        return buffer.getInt(offset + 54, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final ReferencePriceConfigSetDecoder decoder = new ReferencePriceConfigSetDecoder();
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
        builder.append("[ReferencePriceConfigSet](sbeTemplateId=");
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
        builder.append("configVersion=");
        builder.append(this.configVersion());
        builder.append('|');
        builder.append("marketId=");
        builder.append(this.marketId());
        builder.append('|');
        builder.append("mode=");
        builder.append(this.mode());
        builder.append('|');
        builder.append("sourceId=");
        builder.append(this.sourceId());
        builder.append('|');
        builder.append("maxAgeUs=");
        builder.append(this.maxAgeUs());
        builder.append('|');
        builder.append("stepBps=");
        builder.append(this.stepBps());
        builder.append('|');
        builder.append("stepConfirm=");
        builder.append(this.stepConfirm());
        builder.append('|');
        builder.append("maxSkewUs=");
        builder.append(this.maxSkewUs());
        builder.append('|');
        builder.append("collarBps=");
        builder.append(this.collarBps());
        builder.append('|');
        builder.append("required=");
        builder.append(this.required());
        builder.append('|');
        builder.append("haltBps=");
        builder.append(this.haltBps());
        builder.append('|');
        builder.append("haltTrades=");
        builder.append(this.haltTrades());

        limit(originalLimit);

        return builder;
    }
    
    public ReferencePriceConfigSetDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
