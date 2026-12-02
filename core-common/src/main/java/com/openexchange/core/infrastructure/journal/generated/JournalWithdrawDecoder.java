/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.journal.generated;

import org.agrona.DirectBuffer;


/**
 * An APPLIED withdrawal: amount debited from the user's available balance. balanceAfter = post-debit (available + locked) total. clusterTimeUs = deterministic cluster timestamp of the applying log entry, epoch microseconds. requestIdHigh/requestIdLow = the requestId of the applying command, as it carried it; 0/0 only when that command carried none (an ADMIN or TOOL session, or the in-process trusted dispatch, may omit it; a TREASURY session's 0/0 is refused before the engine; a GATEWAY session cannot send a Withdraw). Not finding a withdrawal by its requestId does not prove it was not applied (see the schema description).
 */
@SuppressWarnings("all")
public final class JournalWithdrawDecoder
{
    public static final int BLOCK_LENGTH = 68;
    public static final int TEMPLATE_ID = 3;
    public static final int SCHEMA_ID = 3;
    public static final int SCHEMA_VERSION = 2;
    public static final String SEMANTIC_VERSION = "0.2";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final JournalWithdrawDecoder parentMessage = this;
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

    public JournalWithdrawDecoder wrap(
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

    public JournalWithdrawDecoder wrapAndApplyHeader(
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

    public JournalWithdrawDecoder sbeRewind()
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


    public static int userIdId()
    {
        return 2;
    }

    public static int userIdSinceVersion()
    {
        return 0;
    }

    public static int userIdEncodingOffset()
    {
        return 8;
    }

    public static int userIdEncodingLength()
    {
        return 8;
    }

    public static String userIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long userIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long userIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long userIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long userId()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    public static int assetIdId()
    {
        return 3;
    }

    public static int assetIdSinceVersion()
    {
        return 0;
    }

    public static int assetIdEncodingOffset()
    {
        return 16;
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
        return buffer.getInt(offset + 16, BYTE_ORDER);
    }


    public static int amountId()
    {
        return 4;
    }

    public static int amountSinceVersion()
    {
        return 0;
    }

    public static int amountEncodingOffset()
    {
        return 20;
    }

    public static int amountEncodingLength()
    {
        return 8;
    }

    public static String amountMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long amountNullValue()
    {
        return -9223372036854775808L;
    }

    public static long amountMinValue()
    {
        return -9223372036854775807L;
    }

    public static long amountMaxValue()
    {
        return 9223372036854775807L;
    }

    public long amount()
    {
        return buffer.getLong(offset + 20, BYTE_ORDER);
    }


    public static int balanceAfterId()
    {
        return 5;
    }

    public static int balanceAfterSinceVersion()
    {
        return 0;
    }

    public static int balanceAfterEncodingOffset()
    {
        return 28;
    }

    public static int balanceAfterEncodingLength()
    {
        return 8;
    }

    public static String balanceAfterMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long balanceAfterNullValue()
    {
        return -9223372036854775808L;
    }

    public static long balanceAfterMinValue()
    {
        return -9223372036854775807L;
    }

    public static long balanceAfterMaxValue()
    {
        return 9223372036854775807L;
    }

    public long balanceAfter()
    {
        return buffer.getLong(offset + 28, BYTE_ORDER);
    }


    public static int clusterTimeUsId()
    {
        return 6;
    }

    public static int clusterTimeUsSinceVersion()
    {
        return 0;
    }

    public static int clusterTimeUsEncodingOffset()
    {
        return 36;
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
        return buffer.getLong(offset + 36, BYTE_ORDER);
    }


    public static int logPositionId()
    {
        return 7;
    }

    public static int logPositionSinceVersion()
    {
        return 2;
    }

    public static int logPositionEncodingOffset()
    {
        return 44;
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
        if (parentMessage.actingVersion < 2)
        {
            return -9223372036854775808L;
        }

        return buffer.getLong(offset + 44, BYTE_ORDER);
    }


    public static int requestIdHighId()
    {
        return 8;
    }

    public static int requestIdHighSinceVersion()
    {
        return 2;
    }

    public static int requestIdHighEncodingOffset()
    {
        return 52;
    }

    public static int requestIdHighEncodingLength()
    {
        return 8;
    }

    public static String requestIdHighMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long requestIdHighNullValue()
    {
        return -9223372036854775808L;
    }

    public static long requestIdHighMinValue()
    {
        return -9223372036854775807L;
    }

    public static long requestIdHighMaxValue()
    {
        return 9223372036854775807L;
    }

    public long requestIdHigh()
    {
        if (parentMessage.actingVersion < 2)
        {
            return -9223372036854775808L;
        }

        return buffer.getLong(offset + 52, BYTE_ORDER);
    }


    public static int requestIdLowId()
    {
        return 9;
    }

    public static int requestIdLowSinceVersion()
    {
        return 2;
    }

    public static int requestIdLowEncodingOffset()
    {
        return 60;
    }

    public static int requestIdLowEncodingLength()
    {
        return 8;
    }

    public static String requestIdLowMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long requestIdLowNullValue()
    {
        return -9223372036854775808L;
    }

    public static long requestIdLowMinValue()
    {
        return -9223372036854775807L;
    }

    public static long requestIdLowMaxValue()
    {
        return 9223372036854775807L;
    }

    public long requestIdLow()
    {
        if (parentMessage.actingVersion < 2)
        {
            return -9223372036854775808L;
        }

        return buffer.getLong(offset + 60, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final JournalWithdrawDecoder decoder = new JournalWithdrawDecoder();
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
        builder.append("[JournalWithdraw](sbeTemplateId=");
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
        builder.append("userId=");
        builder.append(this.userId());
        builder.append('|');
        builder.append("assetId=");
        builder.append(this.assetId());
        builder.append('|');
        builder.append("amount=");
        builder.append(this.amount());
        builder.append('|');
        builder.append("balanceAfter=");
        builder.append(this.balanceAfter());
        builder.append('|');
        builder.append("clusterTimeUs=");
        builder.append(this.clusterTimeUs());
        builder.append('|');
        builder.append("logPosition=");
        builder.append(this.logPosition());
        builder.append('|');
        builder.append("requestIdHigh=");
        builder.append(this.requestIdHigh());
        builder.append('|');
        builder.append("requestIdLow=");
        builder.append(this.requestIdLow());

        limit(originalLimit);

        return builder;
    }
    
    public JournalWithdrawDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
