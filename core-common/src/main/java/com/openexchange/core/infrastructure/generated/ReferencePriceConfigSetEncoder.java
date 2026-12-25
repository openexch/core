/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ADMIN: the reference price settings of one market, monotonic configVersion as RiskConfigSet. After a genesis every market is OFF. mode OFF switches it off at once and needs no price service. In mode RECORD: sourceId above 0, maxAgeUs 1000000 to 300000000, stepBps 1 to 10000, stepConfirm 1 to 100, maxSkewUs 0 to 60000000. collarBps, required, haltBps and haltTrades have no rule in this build and must be 0. Anything else is REJECTED reason INVALID. A change of sourceId or mode clears the stored price. Reply ORIGIN AdminAck{refTemplateId 82} and BROADCAST ConfigApplied{REFERENCE, marketId}.
 */
@SuppressWarnings("all")
public final class ReferencePriceConfigSetEncoder
{
    public static final int BLOCK_LENGTH = 58;
    public static final int TEMPLATE_ID = 82;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 14;
    public static final String SEMANTIC_VERSION = "0.14";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ReferencePriceConfigSetEncoder parentMessage = this;
    private MutableDirectBuffer buffer;
    private int offset;
    private int limit;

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

    public MutableDirectBuffer buffer()
    {
        return buffer;
    }

    public int offset()
    {
        return offset;
    }

    public ReferencePriceConfigSetEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public ReferencePriceConfigSetEncoder wrapAndApplyHeader(
        final MutableDirectBuffer buffer, final int offset, final MessageHeaderEncoder headerEncoder)
    {
        headerEncoder
            .wrap(buffer, offset)
            .blockLength(BLOCK_LENGTH)
            .templateId(TEMPLATE_ID)
            .schemaId(SCHEMA_ID)
            .version(SCHEMA_VERSION);

        return wrap(buffer, offset + MessageHeaderEncoder.ENCODED_LENGTH);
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

    public ReferencePriceConfigSetEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder configVersion(final long value)
    {
        buffer.putInt(offset + 8, (int)value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder marketId(final int value)
    {
        buffer.putInt(offset + 12, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder mode(final ReferenceMode value)
    {
        buffer.putByte(offset + 16, (byte)value.value());
        return this;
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

    public ReferencePriceConfigSetEncoder sourceId(final int value)
    {
        buffer.putInt(offset + 17, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder maxAgeUs(final long value)
    {
        buffer.putLong(offset + 21, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder stepBps(final int value)
    {
        buffer.putInt(offset + 29, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder stepConfirm(final int value)
    {
        buffer.putInt(offset + 33, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder maxSkewUs(final long value)
    {
        buffer.putLong(offset + 37, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder collarBps(final int value)
    {
        buffer.putInt(offset + 45, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder required(final BoolFlag value)
    {
        buffer.putByte(offset + 49, (byte)value.value());
        return this;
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

    public ReferencePriceConfigSetEncoder haltBps(final int value)
    {
        buffer.putInt(offset + 50, value, BYTE_ORDER);
        return this;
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

    public ReferencePriceConfigSetEncoder haltTrades(final int value)
    {
        buffer.putInt(offset + 54, value, BYTE_ORDER);
        return this;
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
        if (null == buffer)
        {
            return builder;
        }

        final ReferencePriceConfigSetDecoder decoder = new ReferencePriceConfigSetDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
