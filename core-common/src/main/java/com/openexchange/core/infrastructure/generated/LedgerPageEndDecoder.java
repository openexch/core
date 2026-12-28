/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * Terminates a RequestLedgerPage reply. The three counts are the rows of the page; a reader that holds another number has lost a frame. Every field is the core's state at asOfLogPosition.
 */
@SuppressWarnings("all")
public final class LedgerPageEndDecoder
{
    public static final int BLOCK_LENGTH = 68;
    public static final int TEMPLATE_ID = 123;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final LedgerPageEndDecoder parentMessage = this;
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

    public LedgerPageEndDecoder wrap(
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

    public LedgerPageEndDecoder wrapAndApplyHeader(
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

    public LedgerPageEndDecoder sbeRewind()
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


    public static int usersId()
    {
        return 2;
    }

    public static int usersSinceVersion()
    {
        return 0;
    }

    public static int usersEncodingOffset()
    {
        return 8;
    }

    public static int usersEncodingLength()
    {
        return 4;
    }

    public static String usersMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int usersNullValue()
    {
        return -2147483648;
    }

    public static int usersMinValue()
    {
        return -2147483647;
    }

    public static int usersMaxValue()
    {
        return 2147483647;
    }

    public int users()
    {
        return buffer.getInt(offset + 8, BYTE_ORDER);
    }


    public static int balancesId()
    {
        return 3;
    }

    public static int balancesSinceVersion()
    {
        return 0;
    }

    public static int balancesEncodingOffset()
    {
        return 12;
    }

    public static int balancesEncodingLength()
    {
        return 4;
    }

    public static String balancesMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int balancesNullValue()
    {
        return -2147483648;
    }

    public static int balancesMinValue()
    {
        return -2147483647;
    }

    public static int balancesMaxValue()
    {
        return 2147483647;
    }

    public int balances()
    {
        return buffer.getInt(offset + 12, BYTE_ORDER);
    }


    public static int holdsId()
    {
        return 4;
    }

    public static int holdsSinceVersion()
    {
        return 0;
    }

    public static int holdsEncodingOffset()
    {
        return 16;
    }

    public static int holdsEncodingLength()
    {
        return 4;
    }

    public static String holdsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int holdsNullValue()
    {
        return -2147483648;
    }

    public static int holdsMinValue()
    {
        return -2147483647;
    }

    public static int holdsMaxValue()
    {
        return 2147483647;
    }

    public int holds()
    {
        return buffer.getInt(offset + 16, BYTE_ORDER);
    }


    public static int nextUserIdId()
    {
        return 5;
    }

    public static int nextUserIdSinceVersion()
    {
        return 0;
    }

    public static int nextUserIdEncodingOffset()
    {
        return 20;
    }

    public static int nextUserIdEncodingLength()
    {
        return 8;
    }

    public static String nextUserIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long nextUserIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long nextUserIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long nextUserIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long nextUserId()
    {
        return buffer.getLong(offset + 20, BYTE_ORDER);
    }


    public static int asOfLogPositionId()
    {
        return 6;
    }

    public static int asOfLogPositionSinceVersion()
    {
        return 0;
    }

    public static int asOfLogPositionEncodingOffset()
    {
        return 28;
    }

    public static int asOfLogPositionEncodingLength()
    {
        return 8;
    }

    public static String asOfLogPositionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long asOfLogPositionNullValue()
    {
        return -9223372036854775808L;
    }

    public static long asOfLogPositionMinValue()
    {
        return -9223372036854775807L;
    }

    public static long asOfLogPositionMaxValue()
    {
        return 9223372036854775807L;
    }

    public long asOfLogPosition()
    {
        return buffer.getLong(offset + 28, BYTE_ORDER);
    }


    public static int ledgerChangedAtId()
    {
        return 7;
    }

    public static int ledgerChangedAtSinceVersion()
    {
        return 0;
    }

    public static int ledgerChangedAtEncodingOffset()
    {
        return 36;
    }

    public static int ledgerChangedAtEncodingLength()
    {
        return 8;
    }

    public static String ledgerChangedAtMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long ledgerChangedAtNullValue()
    {
        return -9223372036854775808L;
    }

    public static long ledgerChangedAtMinValue()
    {
        return -9223372036854775807L;
    }

    public static long ledgerChangedAtMaxValue()
    {
        return 9223372036854775807L;
    }

    public long ledgerChangedAt()
    {
        return buffer.getLong(offset + 36, BYTE_ORDER);
    }


    public static int consumePositionId()
    {
        return 8;
    }

    public static int consumePositionSinceVersion()
    {
        return 0;
    }

    public static int consumePositionEncodingOffset()
    {
        return 44;
    }

    public static int consumePositionEncodingLength()
    {
        return 8;
    }

    public static String consumePositionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long consumePositionNullValue()
    {
        return -9223372036854775808L;
    }

    public static long consumePositionMinValue()
    {
        return -9223372036854775807L;
    }

    public static long consumePositionMaxValue()
    {
        return 9223372036854775807L;
    }

    public long consumePosition()
    {
        return buffer.getLong(offset + 44, BYTE_ORDER);
    }


    public static int lastAppliedTradeIdId()
    {
        return 9;
    }

    public static int lastAppliedTradeIdSinceVersion()
    {
        return 0;
    }

    public static int lastAppliedTradeIdEncodingOffset()
    {
        return 52;
    }

    public static int lastAppliedTradeIdEncodingLength()
    {
        return 8;
    }

    public static String lastAppliedTradeIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long lastAppliedTradeIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long lastAppliedTradeIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long lastAppliedTradeIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long lastAppliedTradeId()
    {
        return buffer.getLong(offset + 52, BYTE_ORDER);
    }


    public static int journalSeqId()
    {
        return 10;
    }

    public static int journalSeqSinceVersion()
    {
        return 0;
    }

    public static int journalSeqEncodingOffset()
    {
        return 60;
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
        return buffer.getLong(offset + 60, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final LedgerPageEndDecoder decoder = new LedgerPageEndDecoder();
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
        builder.append("[LedgerPageEnd](sbeTemplateId=");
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
        builder.append("users=");
        builder.append(this.users());
        builder.append('|');
        builder.append("balances=");
        builder.append(this.balances());
        builder.append('|');
        builder.append("holds=");
        builder.append(this.holds());
        builder.append('|');
        builder.append("nextUserId=");
        builder.append(this.nextUserId());
        builder.append('|');
        builder.append("asOfLogPosition=");
        builder.append(this.asOfLogPosition());
        builder.append('|');
        builder.append("ledgerChangedAt=");
        builder.append(this.ledgerChangedAt());
        builder.append('|');
        builder.append("consumePosition=");
        builder.append(this.consumePosition());
        builder.append('|');
        builder.append("lastAppliedTradeId=");
        builder.append(this.lastAppliedTradeId());
        builder.append('|');
        builder.append("journalSeq=");
        builder.append(this.journalSeq());

        limit(originalLimit);

        return builder;
    }
    
    public LedgerPageEndDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
