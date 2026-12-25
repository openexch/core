/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * PRICE: outside prices, one entry per market, 1 to 64 entries, marketId strictly ascending. An unknown state, NONE with a price, LIVE without one, sources 0 on LIVE, or a repeated or descending market makes the frame malformed: refused whole, counted. Otherwise each entry is judged alone. Reply ORIGIN ReferencePriceAck. A market whose price service is lost is left out and goes stale; a frame without entries is never sent.
 */
@SuppressWarnings("all")
public final class ReferencePricesDecoder
{
    public static final int BLOCK_LENGTH = 16;
    public static final int TEMPLATE_ID = 81;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 14;
    public static final String SEMANTIC_VERSION = "0.14";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ReferencePricesDecoder parentMessage = this;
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

    public ReferencePricesDecoder wrap(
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

    public ReferencePricesDecoder wrapAndApplyHeader(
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

    public ReferencePricesDecoder sbeRewind()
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

    public long senderSeq()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    private final PricesDecoder prices = new PricesDecoder(this);

    public static long pricesDecoderId()
    {
        return 20;
    }

    public static int pricesDecoderSinceVersion()
    {
        return 0;
    }

    public PricesDecoder prices()
    {
        prices.wrap(buffer);
        return prices;
    }

    public static final class PricesDecoder
        implements Iterable<PricesDecoder>, java.util.Iterator<PricesDecoder>
    {
        public static final int HEADER_SIZE = 4;
        private final ReferencePricesDecoder parentMessage;
        private DirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int blockLength;

        PricesDecoder(final ReferencePricesDecoder parentMessage)
        {
            this.parentMessage = parentMessage;
        }

        public void wrap(final DirectBuffer buffer)
        {
            if (buffer != this.buffer)
            {
                this.buffer = buffer;
            }

            index = 0;
            final int limit = parentMessage.limit();
            parentMessage.limit(limit + HEADER_SIZE);
            blockLength = (buffer.getShort(limit + 0, BYTE_ORDER) & 0xFFFF);
            count = (buffer.getShort(limit + 2, BYTE_ORDER) & 0xFFFF);
        }

        public PricesDecoder next()
        {
            if (index >= count)
            {
                throw new java.util.NoSuchElementException();
            }

            offset = parentMessage.limit();
            parentMessage.limit(offset + blockLength);
            ++index;

            return this;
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

        public int actingBlockLength()
        {
            return blockLength;
        }

        public int actingVersion()
        {
            return parentMessage.actingVersion;
        }

        public int count()
        {
            return count;
        }

        public java.util.Iterator<PricesDecoder> iterator()
        {
            return this;
        }

        public void remove()
        {
            throw new UnsupportedOperationException();
        }

        public boolean hasNext()
        {
            return index < count;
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

        public int marketId()
        {
            return buffer.getInt(offset + 0, BYTE_ORDER);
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

        public int sourceId()
        {
            return buffer.getInt(offset + 4, BYTE_ORDER);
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

        public short stateRaw()
        {
            if (parentMessage.actingVersion < 14)
            {
                return (short)255;
            }

            return ((short)(buffer.getByte(offset + 8) & 0xFF));
        }

        public ReferencePriceState state()
        {
            if (parentMessage.actingVersion < 14)
            {
                return ReferencePriceState.NULL_VAL;
            }

            return ReferencePriceState.get(((short)(buffer.getByte(offset + 8) & 0xFF)));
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

        public short sources()
        {
            return ((short)(buffer.getByte(offset + 9) & 0xFF));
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

        public long price()
        {
            return buffer.getLong(offset + 10, BYTE_ORDER);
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

        public long priceTimeUs()
        {
            return buffer.getLong(offset + 18, BYTE_ORDER);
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

        public long ageUs()
        {
            return (buffer.getInt(offset + 26, BYTE_ORDER) & 0xFFFF_FFFFL);
        }


        public StringBuilder appendTo(final StringBuilder builder)
        {
            if (null == buffer)
            {
                return builder;
            }

            builder.append('(');
            builder.append("marketId=");
            builder.append(this.marketId());
            builder.append('|');
            builder.append("sourceId=");
            builder.append(this.sourceId());
            builder.append('|');
            builder.append("state=");
            builder.append(this.state());
            builder.append('|');
            builder.append("sources=");
            builder.append(this.sources());
            builder.append('|');
            builder.append("price=");
            builder.append(this.price());
            builder.append('|');
            builder.append("priceTimeUs=");
            builder.append(this.priceTimeUs());
            builder.append('|');
            builder.append("ageUs=");
            builder.append(this.ageUs());
            builder.append(')');

            return builder;
        }
        
        public PricesDecoder sbeSkip()
        {

            return this;
        }
    }

    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final ReferencePricesDecoder decoder = new ReferencePricesDecoder();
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
        builder.append("[ReferencePrices](sbeTemplateId=");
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
        builder.append("senderSeq=");
        builder.append(this.senderSeq());
        builder.append('|');
        builder.append("prices=[");
        final int pricesOriginalOffset = prices.offset;
        final int pricesOriginalIndex = prices.index;
        final PricesDecoder prices = this.prices();
        if (prices.count() > 0)
        {
            while (prices.hasNext())
            {
                prices.next().appendTo(builder);
                builder.append(',');
            }
            builder.setLength(builder.length() - 1);
        }
        prices.offset = pricesOriginalOffset;
        prices.index = pricesOriginalIndex;
        builder.append(']');

        limit(originalLimit);

        return builder;
    }
    
    public ReferencePricesDecoder sbeSkip()
    {
        sbeRewind();
        PricesDecoder prices = this.prices();
        if (prices.count() > 0)
        {
            while (prices.hasNext())
            {
                prices.next();
                prices.sbeSkip();
            }
        }

        return this;
    }
}
