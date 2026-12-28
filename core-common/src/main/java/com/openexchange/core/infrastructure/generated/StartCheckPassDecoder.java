/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN: passes one part of the newest open check that does not answer, or OPERATOR, which only this command passes. It names the check as StartCheckState does; a check that is no longer the newest is REJECTED reason INVALID. A part whose latest answer is older cannot be passed: MATCH_BEHIND or CORE_BEHIND. While the match engine has reported entries this core has not read, in this check or an earlier one, MATCH passes only when neverReadHead names the highest head it reported, HaltState.unreadHead; otherwise START_CHECK. A report like that also takes back a pass given before it, unless that pass named a head at least as high. OPERATOR (v15) is the last part and closes every open check: it is refused with START_CHECK while MATCH or MONEY is open, and with MATCH_BEHIND or CORE_BEHIND; a pass of another part does not pass it. Reply ORIGIN AdminAck{refTemplateId 84}.
 */
@SuppressWarnings("all")
public final class StartCheckPassDecoder
{
    public static final int BLOCK_LENGTH = 33;
    public static final int TEMPLATE_ID = 84;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final StartCheckPassDecoder parentMessage = this;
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

    public StartCheckPassDecoder wrap(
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

    public StartCheckPassDecoder wrapAndApplyHeader(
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

    public StartCheckPassDecoder sbeRewind()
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

    public long term()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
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

    public long checkTimeUs()
    {
        return buffer.getLong(offset + 16, BYTE_ORDER);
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

    public short partRaw()
    {
        if (parentMessage.actingVersion < 14)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 24) & 0xFF));
    }

    public StartCheckPart part()
    {
        if (parentMessage.actingVersion < 14)
        {
            return StartCheckPart.NULL_VAL;
        }

        return StartCheckPart.get(((short)(buffer.getByte(offset + 24) & 0xFF)));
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

    public long neverReadHead()
    {
        if (parentMessage.actingVersion < 15)
        {
            return -9223372036854775808L;
        }

        return buffer.getLong(offset + 25, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final StartCheckPassDecoder decoder = new StartCheckPassDecoder();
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
        builder.append("[StartCheckPass](sbeTemplateId=");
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
        builder.append("term=");
        builder.append(this.term());
        builder.append('|');
        builder.append("checkTimeUs=");
        builder.append(this.checkTimeUs());
        builder.append('|');
        builder.append("part=");
        builder.append(this.part());
        builder.append('|');
        builder.append("neverReadHead=");
        builder.append(this.neverReadHead());

        limit(originalLimit);

        return builder;
    }
    
    public StartCheckPassDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
