/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ADMIN: append one market, its first risk record and up to two new assets to the recorded catalog. Reply AdminAck{78}.
 */
@SuppressWarnings("all")
public final class AddMarketEncoder
{
    public static final int BLOCK_LENGTH = 156;
    public static final int TEMPLATE_ID = 78;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final AddMarketEncoder parentMessage = this;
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

    public AddMarketEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public AddMarketEncoder wrapAndApplyHeader(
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

    public AddMarketEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder genesisId(final long value)
    {
        buffer.putLong(offset + 8, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder expectedConfigVersion(final long value)
    {
        buffer.putInt(offset + 16, (int)value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder marketId(final int value)
    {
        buffer.putInt(offset + 20, value, BYTE_ORDER);
        return this;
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


    public AddMarketEncoder symbol(final int index, final byte value)
    {
        if (index < 0 || index >= 16)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 24 + (index * 1);
        buffer.putByte(pos, value);

        return this;
    }

    public static String symbolCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public AddMarketEncoder putSymbol(final byte[] src, final int srcOffset)
    {
        final int length = 16;
        if (srcOffset < 0 || srcOffset > (src.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
        }

        buffer.putBytes(offset + 24, src, srcOffset, length);

        return this;
    }

    public AddMarketEncoder symbol(final String src)
    {
        final int length = 16;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 24, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 24 + start, (byte)0);
        }

        return this;
    }

    public AddMarketEncoder symbol(final CharSequence src)
    {
        final int length = 16;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 24, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 24 + start, (byte)0);
        }

        return this;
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

    public AddMarketEncoder baseAssetId(final int value)
    {
        buffer.putInt(offset + 40, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder quoteAssetId(final int value)
    {
        buffer.putInt(offset + 44, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder tickSize(final long value)
    {
        buffer.putLong(offset + 48, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder minPrice(final long value)
    {
        buffer.putLong(offset + 56, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxPrice(final long value)
    {
        buffer.putLong(offset + 64, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder lotSize(final long value)
    {
        buffer.putLong(offset + 72, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder minQuantity(final long value)
    {
        buffer.putLong(offset + 80, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxQuantity(final long value)
    {
        buffer.putLong(offset + 88, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder minNotional(final long value)
    {
        buffer.putLong(offset + 96, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxNotional(final long value)
    {
        buffer.putLong(offset + 104, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder priceCollarBps(final long value)
    {
        buffer.putInt(offset + 112, (int)value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxOrdersPerSec(final int value)
    {
        buffer.putInt(offset + 116, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxOrdersPerMin(final int value)
    {
        buffer.putInt(offset + 120, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxOpenOrders(final int value)
    {
        buffer.putInt(offset + 124, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder maxPositionPerMarket(final long value)
    {
        buffer.putLong(offset + 128, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder marketBuySlippageBps(final long value)
    {
        buffer.putInt(offset + 136, (int)value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder examplePrice(final long value)
    {
        buffer.putLong(offset + 140, value, BYTE_ORDER);
        return this;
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

    public AddMarketEncoder exampleQuantity(final long value)
    {
        buffer.putLong(offset + 148, value, BYTE_ORDER);
        return this;
    }


    private final NewAssetsEncoder newAssets = new NewAssetsEncoder(this);

    public static long newAssetsId()
    {
        return 30;
    }

    public NewAssetsEncoder newAssetsCount(final int count)
    {
        newAssets.wrap(buffer, count);
        return newAssets;
    }

    public static final class NewAssetsEncoder
    {
        public static final int HEADER_SIZE = 4;
        private final AddMarketEncoder parentMessage;
        private MutableDirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int initialLimit;

        NewAssetsEncoder(final AddMarketEncoder parentMessage)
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
            buffer.putShort(limit + 0, (short)13, BYTE_ORDER);
            buffer.putShort(limit + 2, (short)count, BYTE_ORDER);
        }

        public NewAssetsEncoder next()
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
            return 13;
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

        public NewAssetsEncoder assetId(final int value)
        {
            buffer.putInt(offset + 0, value, BYTE_ORDER);
            return this;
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


        public NewAssetsEncoder code(final int index, final byte value)
        {
            if (index < 0 || index >= 8)
            {
                throw new IndexOutOfBoundsException("index out of range: index=" + index);
            }

            final int pos = offset + 4 + (index * 1);
            buffer.putByte(pos, value);

            return this;
        }

        public static String codeCharacterEncoding()
        {
            return java.nio.charset.StandardCharsets.US_ASCII.name();
        }

        public NewAssetsEncoder putCode(final byte[] src, final int srcOffset)
        {
            final int length = 8;
            if (srcOffset < 0 || srcOffset > (src.length - length))
            {
                throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
            }

            buffer.putBytes(offset + 4, src, srcOffset, length);

            return this;
        }

        public NewAssetsEncoder code(final String src)
        {
            final int length = 8;
            final int srcLength = null == src ? 0 : src.length();
            if (srcLength > length)
            {
                throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
            }

            buffer.putStringWithoutLengthAscii(offset + 4, src);

            for (int start = srcLength; start < length; ++start)
            {
                buffer.putByte(offset + 4 + start, (byte)0);
            }

            return this;
        }

        public NewAssetsEncoder code(final CharSequence src)
        {
            final int length = 8;
            final int srcLength = null == src ? 0 : src.length();
            if (srcLength > length)
            {
                throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
            }

            buffer.putStringWithoutLengthAscii(offset + 4, src);

            for (int start = srcLength; start < length; ++start)
            {
                buffer.putByte(offset + 4 + start, (byte)0);
            }

            return this;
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

        public NewAssetsEncoder scale(final short value)
        {
            buffer.putByte(offset + 12, (byte)value);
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

        final AddMarketDecoder decoder = new AddMarketDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
