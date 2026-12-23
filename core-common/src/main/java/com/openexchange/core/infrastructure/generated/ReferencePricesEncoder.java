/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * PRICE: outside prices, one entry per market, 1 to 64 entries, marketId strictly ascending. An unknown state, NONE with a price, LIVE without one, sources 0 on LIVE, or a repeated or descending market makes the frame malformed: refused whole, counted. Otherwise each entry is judged alone. Reply ORIGIN ReferencePriceAck. A market whose price service is lost is left out and goes stale; a frame without entries is never sent.
 */
@SuppressWarnings("all")
public final class ReferencePricesEncoder
{
    public static final int BLOCK_LENGTH = 16;
    public static final int TEMPLATE_ID = 81;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 14;
    public static final String SEMANTIC_VERSION = "0.14";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ReferencePricesEncoder parentMessage = this;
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

    public ReferencePricesEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public ReferencePricesEncoder wrapAndApplyHeader(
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

    public ReferencePricesEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
    }


    public static int senderSeqId()
    {
        return 2;
    }

    public static int senderSeqSinceVersion()
    {
        return 0;
    }

    public static int senderSeqEncodingOffset()
    {
        return 8;
    }

    public static int senderSeqEncodingLength()
    {
        return 8;
    }

    public static String senderSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long senderSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long senderSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long senderSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public ReferencePricesEncoder senderSeq(final long value)
    {
        buffer.putLong(offset + 8, value, BYTE_ORDER);
        return this;
    }


    private final PricesEncoder prices = new PricesEncoder(this);

    public static long pricesId()
    {
        return 20;
    }

    public PricesEncoder pricesCount(final int count)
    {
        prices.wrap(buffer, count);
        return prices;
    }

    public static final class PricesEncoder
    {
        public static final int HEADER_SIZE = 4;
        private final ReferencePricesEncoder parentMessage;
        private MutableDirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int initialLimit;

        PricesEncoder(final ReferencePricesEncoder parentMessage)
        {
            this.parentMessage = parentMessage;
        }

        public void wrap(final MutableDirectBuffer buffer, final int count)
        {
            if (count < 0 || count > 65534)
            {
                throw new IllegalArgumentException("count outside allowed range: count=" + count);
            }

            if (buffer != this.buffer)
            {
                this.buffer = buffer;
            }

            index = 0;
            this.count = count;
            final int limit = parentMessage.limit();
            initialLimit = limit;
            parentMessage.limit(limit + HEADER_SIZE);
            buffer.putShort(limit + 0, (short)30, BYTE_ORDER);
            buffer.putShort(limit + 2, (short)count, BYTE_ORDER);
        }

        public PricesEncoder next()
        {
            if (index >= count)
            {
                throw new java.util.NoSuchElementException();
            }

            offset = parentMessage.limit();
            parentMessage.limit(offset + sbeBlockLength());
            ++index;

            return this;
        }

        public int resetCountToIndex()
        {
            count = index;
            buffer.putShort(initialLimit + 2, (short)count, BYTE_ORDER);

            return count;
        }

        public static int countMinValue()
        {
            return 0;
        }

        public static int countMaxValue()
        {
            return 65534;
        }

        public static int sbeHeaderSize()
        {
            return HEADER_SIZE;
        }

        public static int sbeBlockLength()
        {
            return 30;
        }

        public static int marketIdId()
        {
            return 1;
        }

        public static int marketIdSinceVersion()
        {
            return 0;
        }

        public static int marketIdEncodingOffset()
        {
            return 0;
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

        public PricesEncoder marketId(final int value)
        {
            buffer.putInt(offset + 0, value, BYTE_ORDER);
            return this;
        }


        public static int sourceIdId()
        {
            return 2;
        }

        public static int sourceIdSinceVersion()
        {
            return 0;
        }

        public static int sourceIdEncodingOffset()
        {
            return 4;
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

        public PricesEncoder sourceId(final int value)
        {
            buffer.putInt(offset + 4, value, BYTE_ORDER);
            return this;
        }


        public static int stateId()
        {
            return 3;
        }

        public static int stateSinceVersion()
        {
            return 14;
        }

        public static int stateEncodingOffset()
        {
            return 8;
        }

        public static int stateEncodingLength()
        {
            return 1;
        }

        public static String stateMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public PricesEncoder state(final ReferencePriceState value)
        {
            buffer.putByte(offset + 8, (byte)value.value());
            return this;
        }

        public static int sourcesId()
        {
            return 4;
        }

        public static int sourcesSinceVersion()
        {
            return 0;
        }

        public static int sourcesEncodingOffset()
        {
            return 9;
        }

        public static int sourcesEncodingLength()
        {
            return 1;
        }

        public static String sourcesMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static short sourcesNullValue()
        {
            return (short)255;
        }

        public static short sourcesMinValue()
        {
            return (short)0;
        }

        public static short sourcesMaxValue()
        {
            return (short)254;
        }

        public PricesEncoder sources(final short value)
        {
            buffer.putByte(offset + 9, (byte)value);
            return this;
        }


        public static int priceId()
        {
            return 5;
        }

        public static int priceSinceVersion()
        {
            return 0;
        }

        public static int priceEncodingOffset()
        {
            return 10;
        }

        public static int priceEncodingLength()
        {
            return 8;
        }

        public static String priceMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long priceNullValue()
        {
            return -9223372036854775808L;
        }

        public static long priceMinValue()
        {
            return -9223372036854775807L;
        }

        public static long priceMaxValue()
        {
            return 9223372036854775807L;
        }

        public PricesEncoder price(final long value)
        {
            buffer.putLong(offset + 10, value, BYTE_ORDER);
            return this;
        }


        public static int priceTimeUsId()
        {
            return 6;
        }

        public static int priceTimeUsSinceVersion()
        {
            return 0;
        }

        public static int priceTimeUsEncodingOffset()
        {
            return 18;
        }

        public static int priceTimeUsEncodingLength()
        {
            return 8;
        }

        public static String priceTimeUsMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long priceTimeUsNullValue()
        {
            return -9223372036854775808L;
        }

        public static long priceTimeUsMinValue()
        {
            return -9223372036854775807L;
        }

        public static long priceTimeUsMaxValue()
        {
            return 9223372036854775807L;
        }

        public PricesEncoder priceTimeUs(final long value)
        {
            buffer.putLong(offset + 18, value, BYTE_ORDER);
            return this;
        }


        public static int ageUsId()
        {
            return 7;
        }

        public static int ageUsSinceVersion()
        {
            return 0;
        }

        public static int ageUsEncodingOffset()
        {
            return 26;
        }

        public static int ageUsEncodingLength()
        {
            return 4;
        }

        public static String ageUsMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long ageUsNullValue()
        {
            return 4294967295L;
        }

        public static long ageUsMinValue()
        {
            return 0L;
        }

        public static long ageUsMaxValue()
        {
            return 4294967294L;
        }

        public PricesEncoder ageUs(final long value)
        {
            buffer.putInt(offset + 26, (int)value, BYTE_ORDER);
            return this;
        }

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

        final ReferencePricesDecoder decoder = new ReferencePricesDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
