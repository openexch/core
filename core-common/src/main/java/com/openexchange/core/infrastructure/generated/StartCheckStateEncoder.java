/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * BROADCAST control on every change of a start check or of CORE_BEHIND; ORIGIN on RegisterSession of a session with the control channel, and of every PROJECTOR session. No entry in checks = no check is open. openParts: the parts that have not passed for the newest check; olderParts: those of them whose latest answer is older than this core, which StartCheckPass cannot pass. operatorPass is set as long as a check is open.
 */
@SuppressWarnings("all")
public final class StartCheckStateEncoder
{
    public static final int BLOCK_LENGTH = 44;
    public static final int TEMPLATE_ID = 120;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final StartCheckStateEncoder parentMessage = this;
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

    public StartCheckStateEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public StartCheckStateEncoder wrapAndApplyHeader(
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

    public static int atUsId()
    {
        return 1;
    }

    public static int atUsSinceVersion()
    {
        return 0;
    }

    public static int atUsEncodingOffset()
    {
        return 0;
    }

    public static int atUsEncodingLength()
    {
        return 8;
    }

    public static String atUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long atUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long atUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long atUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckStateEncoder atUs(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
    }


    public static int logPositionId()
    {
        return 2;
    }

    public static int logPositionSinceVersion()
    {
        return 0;
    }

    public static int logPositionEncodingOffset()
    {
        return 8;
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

    public StartCheckStateEncoder logPosition(final long value)
    {
        buffer.putLong(offset + 8, value, BYTE_ORDER);
        return this;
    }


    public static int openPartsId()
    {
        return 3;
    }

    public static int openPartsSinceVersion()
    {
        return 14;
    }

    public static int openPartsEncodingOffset()
    {
        return 16;
    }

    public static int openPartsEncodingLength()
    {
        return 1;
    }

    public static String openPartsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    private final StartCheckPartsEncoder openParts = new StartCheckPartsEncoder();

    public StartCheckPartsEncoder openParts()
    {
        openParts.wrap(buffer, offset + 16);
        return openParts;
    }

    public static int olderPartsId()
    {
        return 4;
    }

    public static int olderPartsSinceVersion()
    {
        return 14;
    }

    public static int olderPartsEncodingOffset()
    {
        return 17;
    }

    public static int olderPartsEncodingLength()
    {
        return 1;
    }

    public static String olderPartsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    private final StartCheckPartsEncoder olderParts = new StartCheckPartsEncoder();

    public StartCheckPartsEncoder olderParts()
    {
        olderParts.wrap(buffer, offset + 17);
        return olderParts;
    }

    public static int checksDroppedId()
    {
        return 5;
    }

    public static int checksDroppedSinceVersion()
    {
        return 0;
    }

    public static int checksDroppedEncodingOffset()
    {
        return 18;
    }

    public static int checksDroppedEncodingLength()
    {
        return 1;
    }

    public static String checksDroppedMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public StartCheckStateEncoder checksDropped(final BoolFlag value)
    {
        buffer.putByte(offset + 18, (byte)value.value());
        return this;
    }

    public static int behindCauseId()
    {
        return 6;
    }

    public static int behindCauseSinceVersion()
    {
        return 14;
    }

    public static int behindCauseEncodingOffset()
    {
        return 19;
    }

    public static int behindCauseEncodingLength()
    {
        return 1;
    }

    public static String behindCauseMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public StartCheckStateEncoder behindCause(final CoreBehindCause value)
    {
        buffer.putByte(offset + 19, (byte)value.value());
        return this;
    }

    public static int behindSeqId()
    {
        return 7;
    }

    public static int behindSeqSinceVersion()
    {
        return 0;
    }

    public static int behindSeqEncodingOffset()
    {
        return 20;
    }

    public static int behindSeqEncodingLength()
    {
        return 8;
    }

    public static String behindSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long behindSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long behindSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long behindSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckStateEncoder behindSeq(final long value)
    {
        buffer.putLong(offset + 20, value, BYTE_ORDER);
        return this;
    }


    public static int behindOrderIdId()
    {
        return 8;
    }

    public static int behindOrderIdSinceVersion()
    {
        return 0;
    }

    public static int behindOrderIdEncodingOffset()
    {
        return 28;
    }

    public static int behindOrderIdEncodingLength()
    {
        return 8;
    }

    public static String behindOrderIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long behindOrderIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long behindOrderIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long behindOrderIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckStateEncoder behindOrderId(final long value)
    {
        buffer.putLong(offset + 28, value, BYTE_ORDER);
        return this;
    }


    public static int behindSinceUsId()
    {
        return 9;
    }

    public static int behindSinceUsSinceVersion()
    {
        return 0;
    }

    public static int behindSinceUsEncodingOffset()
    {
        return 36;
    }

    public static int behindSinceUsEncodingLength()
    {
        return 8;
    }

    public static String behindSinceUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long behindSinceUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long behindSinceUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long behindSinceUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public StartCheckStateEncoder behindSinceUs(final long value)
    {
        buffer.putLong(offset + 36, value, BYTE_ORDER);
        return this;
    }


    private final ChecksEncoder checks = new ChecksEncoder(this);

    public static long checksId()
    {
        return 20;
    }

    public ChecksEncoder checksCount(final int count)
    {
        checks.wrap(buffer, count);
        return checks;
    }

    public static final class ChecksEncoder
    {
        public static final int HEADER_SIZE = 4;
        private final StartCheckStateEncoder parentMessage;
        private MutableDirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int initialLimit;

        ChecksEncoder(final StartCheckStateEncoder parentMessage)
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
            buffer.putShort(limit + 0, (short)16, BYTE_ORDER);
            buffer.putShort(limit + 2, (short)count, BYTE_ORDER);
        }

        public ChecksEncoder next()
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
            return 16;
        }

        public static int termId()
        {
            return 1;
        }

        public static int termSinceVersion()
        {
            return 0;
        }

        public static int termEncodingOffset()
        {
            return 0;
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

        public ChecksEncoder term(final long value)
        {
            buffer.putLong(offset + 0, value, BYTE_ORDER);
            return this;
        }


        public static int checkTimeUsId()
        {
            return 2;
        }

        public static int checkTimeUsSinceVersion()
        {
            return 0;
        }

        public static int checkTimeUsEncodingOffset()
        {
            return 8;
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

        public ChecksEncoder checkTimeUs(final long value)
        {
            buffer.putLong(offset + 8, value, BYTE_ORDER);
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

        final StartCheckStateDecoder decoder = new StartCheckStateDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
