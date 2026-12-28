/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN: append one market, its first risk record and up to two new assets to the recorded catalog. Reply AdminAck{78}.
 */
@SuppressWarnings("all")
public final class AddMarketDecoder
{
    public static final int BLOCK_LENGTH = 156;
    public static final int TEMPLATE_ID = 78;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final AddMarketDecoder parentMessage = this;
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

    public AddMarketDecoder wrap(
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

    public AddMarketDecoder wrapAndApplyHeader(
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

    public AddMarketDecoder sbeRewind()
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


    public static int genesisIdId()
    {
        return 2;
    }

    public static int genesisIdSinceVersion()
    {
        return 0;
    }

    public static int genesisIdEncodingOffset()
    {
        return 8;
    }

    public static int genesisIdEncodingLength()
    {
        return 8;
    }

    public static String genesisIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long genesisIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long genesisIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long genesisIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long genesisId()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    public static int expectedConfigVersionId()
    {
        return 3;
    }

    public static int expectedConfigVersionSinceVersion()
    {
        return 0;
    }

    public static int expectedConfigVersionEncodingOffset()
    {
        return 16;
    }

    public static int expectedConfigVersionEncodingLength()
    {
        return 4;
    }

    public static String expectedConfigVersionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long expectedConfigVersionNullValue()
    {
        return 4294967295L;
    }

    public static long expectedConfigVersionMinValue()
    {
        return 0L;
    }

    public static long expectedConfigVersionMaxValue()
    {
        return 4294967294L;
    }

    public long expectedConfigVersion()
    {
        return (buffer.getInt(offset + 16, BYTE_ORDER) & 0xFFFF_FFFFL);
    }


    public static int marketIdId()
    {
        return 4;
    }

    public static int marketIdSinceVersion()
    {
        return 0;
    }

    public static int marketIdEncodingOffset()
    {
        return 20;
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
        return buffer.getInt(offset + 20, BYTE_ORDER);
    }


    public static int symbolId()
    {
        return 5;
    }

    public static int symbolSinceVersion()
    {
        return 0;
    }

    public static int symbolEncodingOffset()
    {
        return 24;
    }

    public static int symbolEncodingLength()
    {
        return 16;
    }

    public static String symbolMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static byte symbolNullValue()
    {
        return (byte)0;
    }

    public static byte symbolMinValue()
    {
        return (byte)32;
    }

    public static byte symbolMaxValue()
    {
        return (byte)126;
    }

    public static int symbolLength()
    {
        return 16;
    }


    public byte symbol(final int index)
    {
        if (index < 0 || index >= 16)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 24 + (index * 1);

        return buffer.getByte(pos);
    }


    public static String symbolCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public int getSymbol(final byte[] dst, final int dstOffset)
    {
        final int length = 16;
        if (dstOffset < 0 || dstOffset > (dst.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + dstOffset);
        }

        buffer.getBytes(offset + 24, dst, dstOffset, length);

        return length;
    }

    public String symbol()
    {
        final byte[] dst = new byte[16];
        buffer.getBytes(offset + 24, dst, 0, 16);

        int end = 0;
        for (; end < 16 && dst[end] != 0; ++end);

        return new String(dst, 0, end, java.nio.charset.StandardCharsets.US_ASCII);
    }


    public int getSymbol(final Appendable value)
    {
        for (int i = 0; i < 16; ++i)
        {
            final int c = buffer.getByte(offset + 24 + i) & 0xFF;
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

        return 16;
    }


    public static int baseAssetIdId()
    {
        return 6;
    }

    public static int baseAssetIdSinceVersion()
    {
        return 0;
    }

    public static int baseAssetIdEncodingOffset()
    {
        return 40;
    }

    public static int baseAssetIdEncodingLength()
    {
        return 4;
    }

    public static String baseAssetIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int baseAssetIdNullValue()
    {
        return -2147483648;
    }

    public static int baseAssetIdMinValue()
    {
        return -2147483647;
    }

    public static int baseAssetIdMaxValue()
    {
        return 2147483647;
    }

    public int baseAssetId()
    {
        return buffer.getInt(offset + 40, BYTE_ORDER);
    }


    public static int quoteAssetIdId()
    {
        return 7;
    }

    public static int quoteAssetIdSinceVersion()
    {
        return 0;
    }

    public static int quoteAssetIdEncodingOffset()
    {
        return 44;
    }

    public static int quoteAssetIdEncodingLength()
    {
        return 4;
    }

    public static String quoteAssetIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int quoteAssetIdNullValue()
    {
        return -2147483648;
    }

    public static int quoteAssetIdMinValue()
    {
        return -2147483647;
    }

    public static int quoteAssetIdMaxValue()
    {
        return 2147483647;
    }

    public int quoteAssetId()
    {
        return buffer.getInt(offset + 44, BYTE_ORDER);
    }


    public static int tickSizeId()
    {
        return 8;
    }

    public static int tickSizeSinceVersion()
    {
        return 0;
    }

    public static int tickSizeEncodingOffset()
    {
        return 48;
    }

    public static int tickSizeEncodingLength()
    {
        return 8;
    }

    public static String tickSizeMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long tickSizeNullValue()
    {
        return -9223372036854775808L;
    }

    public static long tickSizeMinValue()
    {
        return -9223372036854775807L;
    }

    public static long tickSizeMaxValue()
    {
        return 9223372036854775807L;
    }

    public long tickSize()
    {
        return buffer.getLong(offset + 48, BYTE_ORDER);
    }


    public static int minPriceId()
    {
        return 9;
    }

    public static int minPriceSinceVersion()
    {
        return 0;
    }

    public static int minPriceEncodingOffset()
    {
        return 56;
    }

    public static int minPriceEncodingLength()
    {
        return 8;
    }

    public static String minPriceMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long minPriceNullValue()
    {
        return -9223372036854775808L;
    }

    public static long minPriceMinValue()
    {
        return -9223372036854775807L;
    }

    public static long minPriceMaxValue()
    {
        return 9223372036854775807L;
    }

    public long minPrice()
    {
        return buffer.getLong(offset + 56, BYTE_ORDER);
    }


    public static int maxPriceId()
    {
        return 10;
    }

    public static int maxPriceSinceVersion()
    {
        return 0;
    }

    public static int maxPriceEncodingOffset()
    {
        return 64;
    }

    public static int maxPriceEncodingLength()
    {
        return 8;
    }

    public static String maxPriceMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long maxPriceNullValue()
    {
        return -9223372036854775808L;
    }

    public static long maxPriceMinValue()
    {
        return -9223372036854775807L;
    }

    public static long maxPriceMaxValue()
    {
        return 9223372036854775807L;
    }

    public long maxPrice()
    {
        return buffer.getLong(offset + 64, BYTE_ORDER);
    }


    public static int lotSizeId()
    {
        return 11;
    }

    public static int lotSizeSinceVersion()
    {
        return 0;
    }

    public static int lotSizeEncodingOffset()
    {
        return 72;
    }

    public static int lotSizeEncodingLength()
    {
        return 8;
    }

    public static String lotSizeMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long lotSizeNullValue()
    {
        return -9223372036854775808L;
    }

    public static long lotSizeMinValue()
    {
        return -9223372036854775807L;
    }

    public static long lotSizeMaxValue()
    {
        return 9223372036854775807L;
    }

    public long lotSize()
    {
        return buffer.getLong(offset + 72, BYTE_ORDER);
    }


    public static int minQuantityId()
    {
        return 12;
    }

    public static int minQuantitySinceVersion()
    {
        return 0;
    }

    public static int minQuantityEncodingOffset()
    {
        return 80;
    }

    public static int minQuantityEncodingLength()
    {
        return 8;
    }

    public static String minQuantityMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long minQuantityNullValue()
    {
        return -9223372036854775808L;
    }

    public static long minQuantityMinValue()
    {
        return -9223372036854775807L;
    }

    public static long minQuantityMaxValue()
    {
        return 9223372036854775807L;
    }

    public long minQuantity()
    {
        return buffer.getLong(offset + 80, BYTE_ORDER);
    }


    public static int maxQuantityId()
    {
        return 13;
    }

    public static int maxQuantitySinceVersion()
    {
        return 0;
    }

    public static int maxQuantityEncodingOffset()
    {
        return 88;
    }

    public static int maxQuantityEncodingLength()
    {
        return 8;
    }

    public static String maxQuantityMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long maxQuantityNullValue()
    {
        return -9223372036854775808L;
    }

    public static long maxQuantityMinValue()
    {
        return -9223372036854775807L;
    }

    public static long maxQuantityMaxValue()
    {
        return 9223372036854775807L;
    }

    public long maxQuantity()
    {
        return buffer.getLong(offset + 88, BYTE_ORDER);
    }


    public static int minNotionalId()
    {
        return 14;
    }

    public static int minNotionalSinceVersion()
    {
        return 0;
    }

    public static int minNotionalEncodingOffset()
    {
        return 96;
    }

    public static int minNotionalEncodingLength()
    {
        return 8;
    }

    public static String minNotionalMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long minNotionalNullValue()
    {
        return -9223372036854775808L;
    }

    public static long minNotionalMinValue()
    {
        return -9223372036854775807L;
    }

    public static long minNotionalMaxValue()
    {
        return 9223372036854775807L;
    }

    public long minNotional()
    {
        return buffer.getLong(offset + 96, BYTE_ORDER);
    }


    public static int maxNotionalId()
    {
        return 15;
    }

    public static int maxNotionalSinceVersion()
    {
        return 0;
    }

    public static int maxNotionalEncodingOffset()
    {
        return 104;
    }

    public static int maxNotionalEncodingLength()
    {
        return 8;
    }

    public static String maxNotionalMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long maxNotionalNullValue()
    {
        return -9223372036854775808L;
    }

    public static long maxNotionalMinValue()
    {
        return -9223372036854775807L;
    }

    public static long maxNotionalMaxValue()
    {
        return 9223372036854775807L;
    }

    public long maxNotional()
    {
        return buffer.getLong(offset + 104, BYTE_ORDER);
    }


    public static int priceCollarBpsId()
    {
        return 16;
    }

    public static int priceCollarBpsSinceVersion()
    {
        return 0;
    }

    public static int priceCollarBpsEncodingOffset()
    {
        return 112;
    }

    public static int priceCollarBpsEncodingLength()
    {
        return 4;
    }

    public static String priceCollarBpsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long priceCollarBpsNullValue()
    {
        return 4294967295L;
    }

    public static long priceCollarBpsMinValue()
    {
        return 0L;
    }

    public static long priceCollarBpsMaxValue()
    {
        return 4294967294L;
    }

    public long priceCollarBps()
    {
        return (buffer.getInt(offset + 112, BYTE_ORDER) & 0xFFFF_FFFFL);
    }


    public static int maxOrdersPerSecId()
    {
        return 17;
    }

    public static int maxOrdersPerSecSinceVersion()
    {
        return 0;
    }

    public static int maxOrdersPerSecEncodingOffset()
    {
        return 116;
    }

    public static int maxOrdersPerSecEncodingLength()
    {
        return 4;
    }

    public static String maxOrdersPerSecMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxOrdersPerSecNullValue()
    {
        return -2147483648;
    }

    public static int maxOrdersPerSecMinValue()
    {
        return -2147483647;
    }

    public static int maxOrdersPerSecMaxValue()
    {
        return 2147483647;
    }

    public int maxOrdersPerSec()
    {
        return buffer.getInt(offset + 116, BYTE_ORDER);
    }


    public static int maxOrdersPerMinId()
    {
        return 18;
    }

    public static int maxOrdersPerMinSinceVersion()
    {
        return 0;
    }

    public static int maxOrdersPerMinEncodingOffset()
    {
        return 120;
    }

    public static int maxOrdersPerMinEncodingLength()
    {
        return 4;
    }

    public static String maxOrdersPerMinMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxOrdersPerMinNullValue()
    {
        return -2147483648;
    }

    public static int maxOrdersPerMinMinValue()
    {
        return -2147483647;
    }

    public static int maxOrdersPerMinMaxValue()
    {
        return 2147483647;
    }

    public int maxOrdersPerMin()
    {
        return buffer.getInt(offset + 120, BYTE_ORDER);
    }


    public static int maxOpenOrdersId()
    {
        return 19;
    }

    public static int maxOpenOrdersSinceVersion()
    {
        return 0;
    }

    public static int maxOpenOrdersEncodingOffset()
    {
        return 124;
    }

    public static int maxOpenOrdersEncodingLength()
    {
        return 4;
    }

    public static String maxOpenOrdersMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxOpenOrdersNullValue()
    {
        return -2147483648;
    }

    public static int maxOpenOrdersMinValue()
    {
        return -2147483647;
    }

    public static int maxOpenOrdersMaxValue()
    {
        return 2147483647;
    }

    public int maxOpenOrders()
    {
        return buffer.getInt(offset + 124, BYTE_ORDER);
    }


    public static int maxPositionPerMarketId()
    {
        return 20;
    }

    public static int maxPositionPerMarketSinceVersion()
    {
        return 0;
    }

    public static int maxPositionPerMarketEncodingOffset()
    {
        return 128;
    }

    public static int maxPositionPerMarketEncodingLength()
    {
        return 8;
    }

    public static String maxPositionPerMarketMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long maxPositionPerMarketNullValue()
    {
        return -9223372036854775808L;
    }

    public static long maxPositionPerMarketMinValue()
    {
        return -9223372036854775807L;
    }

    public static long maxPositionPerMarketMaxValue()
    {
        return 9223372036854775807L;
    }

    public long maxPositionPerMarket()
    {
        return buffer.getLong(offset + 128, BYTE_ORDER);
    }


    public static int marketBuySlippageBpsId()
    {
        return 21;
    }

    public static int marketBuySlippageBpsSinceVersion()
    {
        return 0;
    }

    public static int marketBuySlippageBpsEncodingOffset()
    {
        return 136;
    }

    public static int marketBuySlippageBpsEncodingLength()
    {
        return 4;
    }

    public static String marketBuySlippageBpsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long marketBuySlippageBpsNullValue()
    {
        return 4294967295L;
    }

    public static long marketBuySlippageBpsMinValue()
    {
        return 0L;
    }

    public static long marketBuySlippageBpsMaxValue()
    {
        return 4294967294L;
    }

    public long marketBuySlippageBps()
    {
        return (buffer.getInt(offset + 136, BYTE_ORDER) & 0xFFFF_FFFFL);
    }


    public static int examplePriceId()
    {
        return 22;
    }

    public static int examplePriceSinceVersion()
    {
        return 0;
    }

    public static int examplePriceEncodingOffset()
    {
        return 140;
    }

    public static int examplePriceEncodingLength()
    {
        return 8;
    }

    public static String examplePriceMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long examplePriceNullValue()
    {
        return -9223372036854775808L;
    }

    public static long examplePriceMinValue()
    {
        return -9223372036854775807L;
    }

    public static long examplePriceMaxValue()
    {
        return 9223372036854775807L;
    }

    public long examplePrice()
    {
        return buffer.getLong(offset + 140, BYTE_ORDER);
    }


    public static int exampleQuantityId()
    {
        return 23;
    }

    public static int exampleQuantitySinceVersion()
    {
        return 0;
    }

    public static int exampleQuantityEncodingOffset()
    {
        return 148;
    }

    public static int exampleQuantityEncodingLength()
    {
        return 8;
    }

    public static String exampleQuantityMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long exampleQuantityNullValue()
    {
        return -9223372036854775808L;
    }

    public static long exampleQuantityMinValue()
    {
        return -9223372036854775807L;
    }

    public static long exampleQuantityMaxValue()
    {
        return 9223372036854775807L;
    }

    public long exampleQuantity()
    {
        return buffer.getLong(offset + 148, BYTE_ORDER);
    }


    private final NewAssetsDecoder newAssets = new NewAssetsDecoder(this);

    public static long newAssetsDecoderId()
    {
        return 30;
    }

    public static int newAssetsDecoderSinceVersion()
    {
        return 0;
    }

    public NewAssetsDecoder newAssets()
    {
        newAssets.wrap(buffer);
        return newAssets;
    }

    public static final class NewAssetsDecoder
        implements Iterable<NewAssetsDecoder>, java.util.Iterator<NewAssetsDecoder>
    {
        public static final int HEADER_SIZE = 4;
        private final AddMarketDecoder parentMessage;
        private DirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int blockLength;

        NewAssetsDecoder(final AddMarketDecoder parentMessage)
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

        public NewAssetsDecoder next()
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
            return 13;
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

        public java.util.Iterator<NewAssetsDecoder> iterator()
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

        public static int assetIdId()
        {
            return 1;
        }

        public static int assetIdSinceVersion()
        {
            return 0;
        }

        public static int assetIdEncodingOffset()
        {
            return 0;
        }

        public static int assetIdEncodingLength()
        {
            return 4;
        }

        public static String assetIdMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static int assetIdNullValue()
        {
            return -2147483648;
        }

        public static int assetIdMinValue()
        {
            return -2147483647;
        }

        public static int assetIdMaxValue()
        {
            return 2147483647;
        }

        public int assetId()
        {
            return buffer.getInt(offset + 0, BYTE_ORDER);
        }


        public static int codeId()
        {
            return 2;
        }

        public static int codeSinceVersion()
        {
            return 0;
        }

        public static int codeEncodingOffset()
        {
            return 4;
        }

        public static int codeEncodingLength()
        {
            return 8;
        }

        public static String codeMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static byte codeNullValue()
        {
            return (byte)0;
        }

        public static byte codeMinValue()
        {
            return (byte)32;
        }

        public static byte codeMaxValue()
        {
            return (byte)126;
        }

        public static int codeLength()
        {
            return 8;
        }


        public byte code(final int index)
        {
            if (index < 0 || index >= 8)
            {
                throw new IndexOutOfBoundsException("index out of range: index=" + index);
            }

            final int pos = offset + 4 + (index * 1);

            return buffer.getByte(pos);
        }


        public static String codeCharacterEncoding()
        {
            return java.nio.charset.StandardCharsets.US_ASCII.name();
        }

        public int getCode(final byte[] dst, final int dstOffset)
        {
            final int length = 8;
            if (dstOffset < 0 || dstOffset > (dst.length - length))
            {
                throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + dstOffset);
            }

            buffer.getBytes(offset + 4, dst, dstOffset, length);

            return length;
        }

        public String code()
        {
            final byte[] dst = new byte[8];
            buffer.getBytes(offset + 4, dst, 0, 8);

            int end = 0;
            for (; end < 8 && dst[end] != 0; ++end);

            return new String(dst, 0, end, java.nio.charset.StandardCharsets.US_ASCII);
        }


        public int getCode(final Appendable value)
        {
            for (int i = 0; i < 8; ++i)
            {
                final int c = buffer.getByte(offset + 4 + i) & 0xFF;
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

            return 8;
        }


        public static int scaleId()
        {
            return 3;
        }

        public static int scaleSinceVersion()
        {
            return 0;
        }

        public static int scaleEncodingOffset()
        {
            return 12;
        }

        public static int scaleEncodingLength()
        {
            return 1;
        }

        public static String scaleMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static short scaleNullValue()
        {
            return (short)255;
        }

        public static short scaleMinValue()
        {
            return (short)0;
        }

        public static short scaleMaxValue()
        {
            return (short)254;
        }

        public short scale()
        {
            return ((short)(buffer.getByte(offset + 12) & 0xFF));
        }


        public StringBuilder appendTo(final StringBuilder builder)
        {
            if (null == buffer)
            {
                return builder;
            }

            builder.append('(');
            builder.append("assetId=");
            builder.append(this.assetId());
            builder.append('|');
            builder.append("code=");
            for (int i = 0; i < codeLength() && this.code(i) > 0; i++)
            {
                builder.append((char)this.code(i));
            }
            builder.append('|');
            builder.append("scale=");
            builder.append(this.scale());
            builder.append(')');

            return builder;
        }
        
        public NewAssetsDecoder sbeSkip()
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

        final AddMarketDecoder decoder = new AddMarketDecoder();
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
        builder.append("[AddMarket](sbeTemplateId=");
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
        builder.append("genesisId=");
        builder.append(this.genesisId());
        builder.append('|');
        builder.append("expectedConfigVersion=");
        builder.append(this.expectedConfigVersion());
        builder.append('|');
        builder.append("marketId=");
        builder.append(this.marketId());
        builder.append('|');
        builder.append("symbol=");
        for (int i = 0; i < symbolLength() && this.symbol(i) > 0; i++)
        {
            builder.append((char)this.symbol(i));
        }
        builder.append('|');
        builder.append("baseAssetId=");
        builder.append(this.baseAssetId());
        builder.append('|');
        builder.append("quoteAssetId=");
        builder.append(this.quoteAssetId());
        builder.append('|');
        builder.append("tickSize=");
        builder.append(this.tickSize());
        builder.append('|');
        builder.append("minPrice=");
        builder.append(this.minPrice());
        builder.append('|');
        builder.append("maxPrice=");
        builder.append(this.maxPrice());
        builder.append('|');
        builder.append("lotSize=");
        builder.append(this.lotSize());
        builder.append('|');
        builder.append("minQuantity=");
        builder.append(this.minQuantity());
        builder.append('|');
        builder.append("maxQuantity=");
        builder.append(this.maxQuantity());
        builder.append('|');
        builder.append("minNotional=");
        builder.append(this.minNotional());
        builder.append('|');
        builder.append("maxNotional=");
        builder.append(this.maxNotional());
        builder.append('|');
        builder.append("priceCollarBps=");
        builder.append(this.priceCollarBps());
        builder.append('|');
        builder.append("maxOrdersPerSec=");
        builder.append(this.maxOrdersPerSec());
        builder.append('|');
        builder.append("maxOrdersPerMin=");
        builder.append(this.maxOrdersPerMin());
        builder.append('|');
        builder.append("maxOpenOrders=");
        builder.append(this.maxOpenOrders());
        builder.append('|');
        builder.append("maxPositionPerMarket=");
        builder.append(this.maxPositionPerMarket());
        builder.append('|');
        builder.append("marketBuySlippageBps=");
        builder.append(this.marketBuySlippageBps());
        builder.append('|');
        builder.append("examplePrice=");
        builder.append(this.examplePrice());
        builder.append('|');
        builder.append("exampleQuantity=");
        builder.append(this.exampleQuantity());
        builder.append('|');
        builder.append("newAssets=[");
        final int newAssetsOriginalOffset = newAssets.offset;
        final int newAssetsOriginalIndex = newAssets.index;
        final NewAssetsDecoder newAssets = this.newAssets();
        if (newAssets.count() > 0)
        {
            while (newAssets.hasNext())
            {
                newAssets.next().appendTo(builder);
                builder.append(',');
            }
            builder.setLength(builder.length() - 1);
        }
        newAssets.offset = newAssetsOriginalOffset;
        newAssets.index = newAssetsOriginalIndex;
        builder.append(']');

        limit(originalLimit);

        return builder;
    }
    
    public AddMarketDecoder sbeSkip()
    {
        sbeRewind();
        NewAssetsDecoder newAssets = this.newAssets();
        if (newAssets.count() > 0)
        {
            while (newAssets.hasNext())
            {
                newAssets.next();
                newAssets.sbeSkip();
            }
        }

        return this;
    }
}
