/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ADMIN: passes one part of the newest open check that does not answer, or OPERATOR, which only this command passes. It names the check as StartCheckState does; a check that is no longer the newest is REJECTED reason INVALID. A part whose latest answer is older cannot be passed: MATCH_BEHIND or CORE_BEHIND. While the match engine has reported entries this core has not read, in this check or an earlier one, MATCH passes only when neverReadHead names the highest head it reported, HaltState.unreadHead; otherwise START_CHECK. A report like that also takes back a pass given before it, unless that pass named a head at least as high. OPERATOR (v15) is the last part and closes every open check: it is refused with START_CHECK while MATCH or MONEY is open, and with MATCH_BEHIND or CORE_BEHIND; a pass of another part does not pass it. Reply ORIGIN AdminAck{refTemplateId 84}.
 */
@SuppressWarnings("all")
public final class StartCheckPassEncoder
{
    public static final int BLOCK_LENGTH = 33;
    public static final int TEMPLATE_ID = 84;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final StartCheckPassEncoder parentMessage = this;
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

    public StartCheckPassEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public StartCheckPassEncoder wrapAndApplyHeader(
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

    public StartCheckPassEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
    }


    public static int termId()
    {
        return 2;
    }

    public static int termSinceVersion()
    {
        return 0;
    }

    public static int termEncodingOffset()
    {
        return 8;
    }

    public static int termEncodingLength()
    {
        return 8;
    }

    public static String termMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long termNullValue()
    {
        return -9223372036854775808L;
    }

    public static long termMinValue()
    {
        return -9223372036854775807L;
    }

    public static long termMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckPassEncoder term(final long value)
    {
        buffer.putLong(offset + 8, value, BYTE_ORDER);
        return this;
    }


    public static int checkTimeUsId()
    {
        return 3;
    }

    public static int checkTimeUsSinceVersion()
    {
        return 0;
    }

    public static int checkTimeUsEncodingOffset()
    {
        return 16;
    }

    public static int checkTimeUsEncodingLength()
    {
        return 8;
    }

    public static String checkTimeUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long checkTimeUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long checkTimeUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long checkTimeUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckPassEncoder checkTimeUs(final long value)
    {
        buffer.putLong(offset + 16, value, BYTE_ORDER);
        return this;
    }


    public static int partId()
    {
        return 4;
    }

    public static int partSinceVersion()
    {
        return 14;
    }

    public static int partEncodingOffset()
    {
        return 24;
    }

    public static int partEncodingLength()
    {
        return 1;
    }

    public static String partMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public StartCheckPassEncoder part(final StartCheckPart value)
    {
        buffer.putByte(offset + 24, (byte)value.value());
        return this;
    }

    public static int neverReadHeadId()
    {
        return 5;
    }

    public static int neverReadHeadSinceVersion()
    {
        return 15;
    }

    public static int neverReadHeadEncodingOffset()
    {
        return 25;
    }

    public static int neverReadHeadEncodingLength()
    {
        return 8;
    }

    public static String neverReadHeadMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long neverReadHeadNullValue()
    {
        return -9223372036854775808L;
    }

    public static long neverReadHeadMinValue()
    {
        return -9223372036854775807L;
    }

    public static long neverReadHeadMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckPassEncoder neverReadHead(final long value)
    {
        buffer.putLong(offset + 25, value, BYTE_ORDER);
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

        final StartCheckPassDecoder decoder = new StartCheckPassDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
