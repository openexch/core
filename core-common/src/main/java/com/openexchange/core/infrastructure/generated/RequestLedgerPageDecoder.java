/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN or TOOL with every user in scope, read-only: the balances and holds of the users above afterUserId whose balances or holds changed after log position changedSince, in ascending userId, answered with LedgerPage frames and one LedgerPageEnd. A page always ends at the end of a user. To read the whole ledger at one position: read every page with changedSince 0; then ask from the start with changedSince = the asOfLogPosition of the first page and replace the users it names, and repeat that, each time with the position of the round before, until one answer holds every changed user (nextUserId 0 on the first page). The ledger read is then the ledger at that answer's asOfLogPosition.
 */
@SuppressWarnings("all")
public final class RequestLedgerPageDecoder
{
    public static final int BLOCK_LENGTH = 28;
    public static final int TEMPLATE_ID = 86;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final RequestLedgerPageDecoder parentMessage = this;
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

    public RequestLedgerPageDecoder wrap(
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

    public RequestLedgerPageDecoder wrapAndApplyHeader(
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

    public RequestLedgerPageDecoder sbeRewind()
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


    public static int changedSinceId()
    {
        return 2;
    }

    public static int changedSinceSinceVersion()
    {
        return 0;
    }

    public static int changedSinceEncodingOffset()
    {
        return 8;
    }

    public static int changedSinceEncodingLength()
    {
        return 8;
    }

    public static String changedSinceMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long changedSinceNullValue()
    {
        return -9223372036854775808L;
    }

    public static long changedSinceMinValue()
    {
        return -9223372036854775807L;
    }

    public static long changedSinceMaxValue()
    {
        return 9223372036854775807L;
    }

    public long changedSince()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    public static int afterUserIdId()
    {
        return 3;
    }

    public static int afterUserIdSinceVersion()
    {
        return 0;
    }

    public static int afterUserIdEncodingOffset()
    {
        return 16;
    }

    public static int afterUserIdEncodingLength()
    {
        return 8;
    }

    public static String afterUserIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long afterUserIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long afterUserIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long afterUserIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long afterUserId()
    {
        return buffer.getLong(offset + 16, BYTE_ORDER);
    }


    public static int maxRowsId()
    {
        return 4;
    }

    public static int maxRowsSinceVersion()
    {
        return 0;
    }

    public static int maxRowsEncodingOffset()
    {
        return 24;
    }

    public static int maxRowsEncodingLength()
    {
        return 4;
    }

    public static String maxRowsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxRowsNullValue()
    {
        return -2147483648;
    }

    public static int maxRowsMinValue()
    {
        return -2147483647;
    }

    public static int maxRowsMaxValue()
    {
        return 2147483647;
    }

    public int maxRows()
    {
        return buffer.getInt(offset + 24, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final RequestLedgerPageDecoder decoder = new RequestLedgerPageDecoder();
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
        builder.append("[RequestLedgerPage](sbeTemplateId=");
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
        builder.append("changedSince=");
        builder.append(this.changedSince());
        builder.append('|');
        builder.append("afterUserId=");
        builder.append(this.afterUserId());
        builder.append('|');
        builder.append("maxRows=");
        builder.append(this.maxRows());

        limit(originalLimit);

        return builder;
    }
    
    public RequestLedgerPageDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
