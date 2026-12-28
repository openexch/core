/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.journal.generated;

import org.agrona.DirectBuffer;


/**
 * A market the running core appended to its recorded catalog. It moves no money and takes the next journalSeq, before any movement of the market or of its new assets; when nothing was journaled before it, the opening-balance epoch rows precede it. assetCount = the assets of the catalog after the addition (their ids are 0 to assetCount - 1). clusterTimeUs and logPosition are those of the applying log entry, as on a movement.
 */
@SuppressWarnings("all")
public final class JournalMarketAddedDecoder
{
    public static final int BLOCK_LENGTH = 40;
    public static final int TEMPLATE_ID = 5;
    public static final int SCHEMA_ID = 3;
    public static final int SCHEMA_VERSION = 3;
    public static final String SEMANTIC_VERSION = "0.3";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final JournalMarketAddedDecoder parentMessage = this;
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

    public JournalMarketAddedDecoder wrap(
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

    public JournalMarketAddedDecoder wrapAndApplyHeader(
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

    public JournalMarketAddedDecoder sbeRewind()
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

    public static int journalSeqId()
    {
        return 1;
    }

    public static int journalSeqSinceVersion()
    {
        return 0;
    }

    public static int journalSeqEncodingOffset()
    {
        return 0;
    }

    public static int journalSeqEncodingLength()
    {
        return 8;
    }

    public static String journalSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long journalSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long journalSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long journalSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public long journalSeq()
    {
        return buffer.getLong(offset + 0, BYTE_ORDER);
    }


    public static int clusterTimeUsId()
    {
        return 2;
    }

    public static int clusterTimeUsSinceVersion()
    {
        return 0;
    }

    public static int clusterTimeUsEncodingOffset()
    {
        return 8;
    }

    public static int clusterTimeUsEncodingLength()
    {
        return 8;
    }

    public static String clusterTimeUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long clusterTimeUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long clusterTimeUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long clusterTimeUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public long clusterTimeUs()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    public static int logPositionId()
    {
        return 3;
    }

    public static int logPositionSinceVersion()
    {
        return 0;
    }

    public static int logPositionEncodingOffset()
    {
        return 16;
    }

    public static int logPositionEncodingLength()
    {
        return 8;
    }

    public static String logPositionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long logPositionNullValue()
    {
        return -9223372036854775808L;
    }

    public static long logPositionMinValue()
    {
        return -9223372036854775807L;
    }

    public static long logPositionMaxValue()
    {
        return 9223372036854775807L;
    }

    public long logPosition()
    {
        return buffer.getLong(offset + 16, BYTE_ORDER);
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
        return 24;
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
        return buffer.getInt(offset + 24, BYTE_ORDER);
    }


    public static int baseAssetIdId()
    {
        return 5;
    }

    public static int baseAssetIdSinceVersion()
    {
        return 0;
    }

    public static int baseAssetIdEncodingOffset()
    {
        return 28;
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
        return buffer.getInt(offset + 28, BYTE_ORDER);
    }


    public static int quoteAssetIdId()
    {
        return 6;
    }

    public static int quoteAssetIdSinceVersion()
    {
        return 0;
    }

    public static int quoteAssetIdEncodingOffset()
    {
        return 32;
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
        return buffer.getInt(offset + 32, BYTE_ORDER);
    }


    public static int assetCountId()
    {
        return 7;
    }

    public static int assetCountSinceVersion()
    {
        return 0;
    }

    public static int assetCountEncodingOffset()
    {
        return 36;
    }

    public static int assetCountEncodingLength()
    {
        return 4;
    }

    public static String assetCountMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int assetCountNullValue()
    {
        return -2147483648;
    }

    public static int assetCountMinValue()
    {
        return -2147483647;
    }

    public static int assetCountMaxValue()
    {
        return 2147483647;
    }

    public int assetCount()
    {
        return buffer.getInt(offset + 36, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final JournalMarketAddedDecoder decoder = new JournalMarketAddedDecoder();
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
        builder.append("[JournalMarketAdded](sbeTemplateId=");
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
        builder.append("journalSeq=");
        builder.append(this.journalSeq());
        builder.append('|');
        builder.append("clusterTimeUs=");
        builder.append(this.clusterTimeUs());
        builder.append('|');
        builder.append("logPosition=");
        builder.append(this.logPosition());
        builder.append('|');
        builder.append("marketId=");
        builder.append(this.marketId());
        builder.append('|');
        builder.append("baseAssetId=");
        builder.append(this.baseAssetId());
        builder.append('|');
        builder.append("quoteAssetId=");
        builder.append(this.quoteAssetId());
        builder.append('|');
        builder.append("assetCount=");
        builder.append(this.assetCount());

        limit(originalLimit);

        return builder;
    }
    
    public JournalMarketAddedDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
