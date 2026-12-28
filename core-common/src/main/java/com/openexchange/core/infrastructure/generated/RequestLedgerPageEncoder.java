/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ADMIN or TOOL with every user in scope, read-only: the balances and holds of the users above afterUserId whose balances or holds changed after log position changedSince, in ascending userId, answered with LedgerPage frames and one LedgerPageEnd. A page always ends at the end of a user. To read the whole ledger at one position: read every page with changedSince 0; then ask from the start with changedSince = the asOfLogPosition of the first page and replace the users it names, and repeat that, each time with the position of the round before, until one answer holds every changed user (nextUserId 0 on the first page). The ledger read is then the ledger at that answer's asOfLogPosition.
 */
@SuppressWarnings("all")
public final class RequestLedgerPageEncoder
{
    public static final int BLOCK_LENGTH = 28;
    public static final int TEMPLATE_ID = 86;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final RequestLedgerPageEncoder parentMessage = this;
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

    public RequestLedgerPageEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public RequestLedgerPageEncoder wrapAndApplyHeader(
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

    public RequestLedgerPageEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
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

    public RequestLedgerPageEncoder changedSince(final long value)
    {
        buffer.putLong(offset + 8, value, BYTE_ORDER);
        return this;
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

    public RequestLedgerPageEncoder afterUserId(final long value)
    {
        buffer.putLong(offset + 16, value, BYTE_ORDER);
        return this;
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

    public RequestLedgerPageEncoder maxRows(final int value)
    {
        buffer.putInt(offset + 24, value, BYTE_ORDER);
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

        final RequestLedgerPageDecoder decoder = new RequestLedgerPageDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
