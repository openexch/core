/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * BROADCAST control on every change of a start check or of CORE_BEHIND; ORIGIN on RegisterSession of a session with the control channel, and of every PROJECTOR session. No entry in checks = no check is open. openParts: the parts that have not passed for the newest check; olderParts: those of them whose latest answer is older than this core, which StartCheckPass cannot pass. operatorPass is set as long as a check is open.
 */
@SuppressWarnings("all")
public final class StartCheckStateDecoder
{
    public static final int BLOCK_LENGTH = 44;
    public static final int TEMPLATE_ID = 120;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final StartCheckStateDecoder parentMessage = this;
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

    public StartCheckStateDecoder wrap(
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

    public StartCheckStateDecoder wrapAndApplyHeader(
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

    public StartCheckStateDecoder sbeRewind()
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

    public long atUs()
    {
        return buffer.getLong(offset + 0, BYTE_ORDER);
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

    public long logPosition()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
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

    private final StartCheckPartsDecoder openParts = new StartCheckPartsDecoder();

    public StartCheckPartsDecoder openParts()
    {
        if (parentMessage.actingVersion < 14)
        {
            return null;
        }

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

    private final StartCheckPartsDecoder olderParts = new StartCheckPartsDecoder();

    public StartCheckPartsDecoder olderParts()
    {
        if (parentMessage.actingVersion < 14)
        {
            return null;
        }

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

    public short checksDroppedRaw()
    {
        return ((short)(buffer.getByte(offset + 18) & 0xFF));
    }

    public BoolFlag checksDropped()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 18) & 0xFF)));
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

    public short behindCauseRaw()
    {
        if (parentMessage.actingVersion < 14)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 19) & 0xFF));
    }

    public CoreBehindCause behindCause()
    {
        if (parentMessage.actingVersion < 14)
        {
            return CoreBehindCause.NULL_VAL;
        }

        return CoreBehindCause.get(((short)(buffer.getByte(offset + 19) & 0xFF)));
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

    public long behindSeq()
    {
        return buffer.getLong(offset + 20, BYTE_ORDER);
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

    public long behindOrderId()
    {
        return buffer.getLong(offset + 28, BYTE_ORDER);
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

    public long behindSinceUs()
    {
        return buffer.getLong(offset + 36, BYTE_ORDER);
    }


    private final ChecksDecoder checks = new ChecksDecoder(this);

    public static long checksDecoderId()
    {
        return 20;
    }

    public static int checksDecoderSinceVersion()
    {
        return 0;
    }

    public ChecksDecoder checks()
    {
        checks.wrap(buffer);
        return checks;
    }

    public static final class ChecksDecoder
        implements Iterable<ChecksDecoder>, java.util.Iterator<ChecksDecoder>
    {
        public static final int HEADER_SIZE = 4;
        private final StartCheckStateDecoder parentMessage;
        private DirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int blockLength;

        ChecksDecoder(final StartCheckStateDecoder parentMessage)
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

        public ChecksDecoder next()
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
            return 16;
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

        public java.util.Iterator<ChecksDecoder> iterator()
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

        public long term()
        {
            return buffer.getLong(offset + 0, BYTE_ORDER);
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

        public long checkTimeUs()
        {
            return buffer.getLong(offset + 8, BYTE_ORDER);
        }


        public StringBuilder appendTo(final StringBuilder builder)
        {
            if (null == buffer)
            {
                return builder;
            }

            builder.append('(');
            builder.append("term=");
            builder.append(this.term());
            builder.append('|');
            builder.append("checkTimeUs=");
            builder.append(this.checkTimeUs());
            builder.append(')');

            return builder;
        }
        
        public ChecksDecoder sbeSkip()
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

        final StartCheckStateDecoder decoder = new StartCheckStateDecoder();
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
        builder.append("[StartCheckState](sbeTemplateId=");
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
        builder.append("atUs=");
        builder.append(this.atUs());
        builder.append('|');
        builder.append("logPosition=");
        builder.append(this.logPosition());
        builder.append('|');
        builder.append("openParts=");
        final StartCheckPartsDecoder openParts = this.openParts();
        if (null != openParts)
        {
            openParts.appendTo(builder);
        }
        else
        {
            builder.append("null");
        }
        builder.append('|');
        builder.append("olderParts=");
        final StartCheckPartsDecoder olderParts = this.olderParts();
        if (null != olderParts)
        {
            olderParts.appendTo(builder);
        }
        else
        {
            builder.append("null");
        }
        builder.append('|');
        builder.append("checksDropped=");
        builder.append(this.checksDropped());
        builder.append('|');
        builder.append("behindCause=");
        builder.append(this.behindCause());
        builder.append('|');
        builder.append("behindSeq=");
        builder.append(this.behindSeq());
        builder.append('|');
        builder.append("behindOrderId=");
        builder.append(this.behindOrderId());
        builder.append('|');
        builder.append("behindSinceUs=");
        builder.append(this.behindSinceUs());
        builder.append('|');
        builder.append("checks=[");
        final int checksOriginalOffset = checks.offset;
        final int checksOriginalIndex = checks.index;
        final ChecksDecoder checks = this.checks();
        if (checks.count() > 0)
        {
            while (checks.hasNext())
            {
                checks.next().appendTo(builder);
                builder.append(',');
            }
            builder.setLength(builder.length() - 1);
        }
        checks.offset = checksOriginalOffset;
        checks.index = checksOriginalIndex;
        builder.append(']');

        limit(originalLimit);

        return builder;
    }
    
    public StartCheckStateDecoder sbeSkip()
    {
        sbeRewind();
        ChecksDecoder checks = this.checks();
        if (checks.count() > 0)
        {
            while (checks.hasNext())
            {
                checks.next();
                checks.sbeSkip();
            }
        }

        return this;
    }
}
