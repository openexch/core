/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ORIGIN reply to RequestHaltState: the core's state at asOfLogPosition
 */
@SuppressWarnings("all")
public final class HaltStateDecoder
{
    public static final int BLOCK_LENGTH = 131;
    public static final int TEMPLATE_ID = 122;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final HaltStateDecoder parentMessage = this;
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

    public HaltStateDecoder wrap(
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

    public HaltStateDecoder wrapAndApplyHeader(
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

    public HaltStateDecoder sbeRewind()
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


    public static int asOfLogPositionId()
    {
        return 2;
    }

    public static int asOfLogPositionSinceVersion()
    {
        return 0;
    }

    public static int asOfLogPositionEncodingOffset()
    {
        return 8;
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
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    public static int gateReasonsId()
    {
        return 3;
    }

    public static int gateReasonsSinceVersion()
    {
        return 0;
    }

    public static int gateReasonsEncodingOffset()
    {
        return 16;
    }

    public static int gateReasonsEncodingLength()
    {
        return 4;
    }

    public static String gateReasonsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    private final GateReasonsDecoder gateReasons = new GateReasonsDecoder();

    /**
     * of the global order entry gate; 0 = open
     *
     * @return GateReasonsDecoder : of the global order entry gate; 0 = open
     */
    public GateReasonsDecoder gateReasons()
    {
        gateReasons.wrap(buffer, offset + 16);
        return gateReasons;
    }

    public static int feedCursorId()
    {
        return 4;
    }

    public static int feedCursorSinceVersion()
    {
        return 0;
    }

    public static int feedCursorEncodingOffset()
    {
        return 20;
    }

    public static int feedCursorEncodingLength()
    {
        return 8;
    }

    public static String feedCursorMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long feedCursorNullValue()
    {
        return -9223372036854775808L;
    }

    public static long feedCursorMinValue()
    {
        return -9223372036854775807L;
    }

    public static long feedCursorMaxValue()
    {
        return 9223372036854775807L;
    }

    public long feedCursor()
    {
        return buffer.getLong(offset + 20, BYTE_ORDER);
    }


    public static int latchReasonId()
    {
        return 5;
    }

    public static int latchReasonSinceVersion()
    {
        return 0;
    }

    public static int latchReasonEncodingOffset()
    {
        return 28;
    }

    public static int latchReasonEncodingLength()
    {
        return 1;
    }

    public static String latchReasonMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short latchReasonRaw()
    {
        return ((short)(buffer.getByte(offset + 28) & 0xFF));
    }

    public FeedHaltReason latchReason()
    {
        return FeedHaltReason.get(((short)(buffer.getByte(offset + 28) & 0xFF)));
    }


    public static int latchExpectedSeqId()
    {
        return 6;
    }

    public static int latchExpectedSeqSinceVersion()
    {
        return 0;
    }

    public static int latchExpectedSeqEncodingOffset()
    {
        return 29;
    }

    public static int latchExpectedSeqEncodingLength()
    {
        return 8;
    }

    public static String latchExpectedSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long latchExpectedSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long latchExpectedSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long latchExpectedSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public long latchExpectedSeq()
    {
        return buffer.getLong(offset + 29, BYTE_ORDER);
    }


    public static int latchSeenSeqId()
    {
        return 7;
    }

    public static int latchSeenSeqSinceVersion()
    {
        return 0;
    }

    public static int latchSeenSeqEncodingOffset()
    {
        return 37;
    }

    public static int latchSeenSeqEncodingLength()
    {
        return 8;
    }

    public static String latchSeenSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long latchSeenSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long latchSeenSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long latchSeenSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public long latchSeenSeq()
    {
        return buffer.getLong(offset + 37, BYTE_ORDER);
    }


    public static int skipSeqId()
    {
        return 8;
    }

    public static int skipSeqSinceVersion()
    {
        return 0;
    }

    public static int skipSeqEncodingOffset()
    {
        return 45;
    }

    public static int skipSeqEncodingLength()
    {
        return 8;
    }

    public static String skipSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long skipSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long skipSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long skipSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public long skipSeq()
    {
        return buffer.getLong(offset + 45, BYTE_ORDER);
    }


    public static int skipTradeIdId()
    {
        return 9;
    }

    public static int skipTradeIdSinceVersion()
    {
        return 0;
    }

    public static int skipTradeIdEncodingOffset()
    {
        return 53;
    }

    public static int skipTradeIdEncodingLength()
    {
        return 8;
    }

    public static String skipTradeIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long skipTradeIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long skipTradeIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long skipTradeIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long skipTradeId()
    {
        return buffer.getLong(offset + 53, BYTE_ORDER);
    }


    public static int latchLogPositionId()
    {
        return 10;
    }

    public static int latchLogPositionSinceVersion()
    {
        return 0;
    }

    public static int latchLogPositionEncodingOffset()
    {
        return 61;
    }

    public static int latchLogPositionEncodingLength()
    {
        return 8;
    }

    public static String latchLogPositionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long latchLogPositionNullValue()
    {
        return -9223372036854775808L;
    }

    public static long latchLogPositionMinValue()
    {
        return -9223372036854775807L;
    }

    public static long latchLogPositionMaxValue()
    {
        return 9223372036854775807L;
    }

    public long latchLogPosition()
    {
        return buffer.getLong(offset + 61, BYTE_ORDER);
    }


    public static int gapOverflowId()
    {
        return 11;
    }

    public static int gapOverflowSinceVersion()
    {
        return 0;
    }

    public static int gapOverflowEncodingOffset()
    {
        return 69;
    }

    public static int gapOverflowEncodingLength()
    {
        return 1;
    }

    public static String gapOverflowMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short gapOverflowRaw()
    {
        return ((short)(buffer.getByte(offset + 69) & 0xFF));
    }

    public BoolFlag gapOverflow()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 69) & 0xFF)));
    }


    public static int overflowExpectedSeqId()
    {
        return 12;
    }

    public static int overflowExpectedSeqSinceVersion()
    {
        return 0;
    }

    public static int overflowExpectedSeqEncodingOffset()
    {
        return 70;
    }

    public static int overflowExpectedSeqEncodingLength()
    {
        return 8;
    }

    public static String overflowExpectedSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long overflowExpectedSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long overflowExpectedSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long overflowExpectedSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public long overflowExpectedSeq()
    {
        return buffer.getLong(offset + 70, BYTE_ORDER);
    }


    public static int overflowSeenSeqId()
    {
        return 13;
    }

    public static int overflowSeenSeqSinceVersion()
    {
        return 0;
    }

    public static int overflowSeenSeqEncodingOffset()
    {
        return 78;
    }

    public static int overflowSeenSeqEncodingLength()
    {
        return 8;
    }

    public static String overflowSeenSeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long overflowSeenSeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long overflowSeenSeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long overflowSeenSeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public long overflowSeenSeq()
    {
        return buffer.getLong(offset + 78, BYTE_ORDER);
    }


    public static int openPartsId()
    {
        return 14;
    }

    public static int openPartsSinceVersion()
    {
        return 14;
    }

    public static int openPartsEncodingOffset()
    {
        return 86;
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

    /**
     * as in StartCheckState
     *
     * @return StartCheckPartsDecoder : as in StartCheckState
     */
    public StartCheckPartsDecoder openParts()
    {
        if (parentMessage.actingVersion < 14)
        {
            return null;
        }

        openParts.wrap(buffer, offset + 86);
        return openParts;
    }

    public static int olderPartsId()
    {
        return 15;
    }

    public static int olderPartsSinceVersion()
    {
        return 14;
    }

    public static int olderPartsEncodingOffset()
    {
        return 87;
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

    /**
     * as in StartCheckState
     *
     * @return StartCheckPartsDecoder : as in StartCheckState
     */
    public StartCheckPartsDecoder olderParts()
    {
        if (parentMessage.actingVersion < 14)
        {
            return null;
        }

        olderParts.wrap(buffer, offset + 87);
        return olderParts;
    }

    public static int checksDroppedId()
    {
        return 16;
    }

    public static int checksDroppedSinceVersion()
    {
        return 0;
    }

    public static int checksDroppedEncodingOffset()
    {
        return 88;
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
        return ((short)(buffer.getByte(offset + 88) & 0xFF));
    }

    public BoolFlag checksDropped()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 88) & 0xFF)));
    }


    public static int matchHeadId()
    {
        return 17;
    }

    public static int matchHeadSinceVersion()
    {
        return 0;
    }

    public static int matchHeadEncodingOffset()
    {
        return 89;
    }

    public static int matchHeadEncodingLength()
    {
        return 8;
    }

    public static String matchHeadMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long matchHeadNullValue()
    {
        return -9223372036854775808L;
    }

    public static long matchHeadMinValue()
    {
        return -9223372036854775807L;
    }

    public static long matchHeadMaxValue()
    {
        return 9223372036854775807L;
    }

    public long matchHead()
    {
        return buffer.getLong(offset + 89, BYTE_ORDER);
    }


    public static int moneyAnsweredId()
    {
        return 18;
    }

    public static int moneyAnsweredSinceVersion()
    {
        return 0;
    }

    public static int moneyAnsweredEncodingOffset()
    {
        return 97;
    }

    public static int moneyAnsweredEncodingLength()
    {
        return 1;
    }

    public static String moneyAnsweredMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short moneyAnsweredRaw()
    {
        return ((short)(buffer.getByte(offset + 97) & 0xFF));
    }

    public BoolFlag moneyAnswered()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 97) & 0xFF)));
    }


    public static int behindCauseId()
    {
        return 19;
    }

    public static int behindCauseSinceVersion()
    {
        return 14;
    }

    public static int behindCauseEncodingOffset()
    {
        return 98;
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

        return ((short)(buffer.getByte(offset + 98) & 0xFF));
    }

    public CoreBehindCause behindCause()
    {
        if (parentMessage.actingVersion < 14)
        {
            return CoreBehindCause.NULL_VAL;
        }

        return CoreBehindCause.get(((short)(buffer.getByte(offset + 98) & 0xFF)));
    }


    public static int unreadHeadId()
    {
        return 22;
    }

    public static int unreadHeadSinceVersion()
    {
        return 0;
    }

    public static int unreadHeadEncodingOffset()
    {
        return 99;
    }

    public static int unreadHeadEncodingLength()
    {
        return 8;
    }

    public static String unreadHeadMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long unreadHeadNullValue()
    {
        return -9223372036854775808L;
    }

    public static long unreadHeadMinValue()
    {
        return -9223372036854775807L;
    }

    public static long unreadHeadMaxValue()
    {
        return 9223372036854775807L;
    }

    public long unreadHead()
    {
        return buffer.getLong(offset + 99, BYTE_ORDER);
    }


    public static int gaveUpHeadId()
    {
        return 23;
    }

    public static int gaveUpHeadSinceVersion()
    {
        return 0;
    }

    public static int gaveUpHeadEncodingOffset()
    {
        return 107;
    }

    public static int gaveUpHeadEncodingLength()
    {
        return 8;
    }

    public static String gaveUpHeadMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long gaveUpHeadNullValue()
    {
        return -9223372036854775808L;
    }

    public static long gaveUpHeadMinValue()
    {
        return -9223372036854775807L;
    }

    public static long gaveUpHeadMaxValue()
    {
        return 9223372036854775807L;
    }

    public long gaveUpHead()
    {
        return buffer.getLong(offset + 107, BYTE_ORDER);
    }


    public static int gaveUpCursorId()
    {
        return 24;
    }

    public static int gaveUpCursorSinceVersion()
    {
        return 0;
    }

    public static int gaveUpCursorEncodingOffset()
    {
        return 115;
    }

    public static int gaveUpCursorEncodingLength()
    {
        return 8;
    }

    public static String gaveUpCursorMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long gaveUpCursorNullValue()
    {
        return -9223372036854775808L;
    }

    public static long gaveUpCursorMinValue()
    {
        return -9223372036854775807L;
    }

    public static long gaveUpCursorMaxValue()
    {
        return 9223372036854775807L;
    }

    public long gaveUpCursor()
    {
        return buffer.getLong(offset + 115, BYTE_ORDER);
    }


    public static int gaveUpAtUsId()
    {
        return 25;
    }

    public static int gaveUpAtUsSinceVersion()
    {
        return 0;
    }

    public static int gaveUpAtUsEncodingOffset()
    {
        return 123;
    }

    public static int gaveUpAtUsEncodingLength()
    {
        return 8;
    }

    public static String gaveUpAtUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long gaveUpAtUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long gaveUpAtUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long gaveUpAtUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public long gaveUpAtUs()
    {
        return buffer.getLong(offset + 123, BYTE_ORDER);
    }


    private final GapsDecoder gaps = new GapsDecoder(this);

    public static long gapsDecoderId()
    {
        return 20;
    }

    public static int gapsDecoderSinceVersion()
    {
        return 0;
    }

    public GapsDecoder gaps()
    {
        gaps.wrap(buffer);
        return gaps;
    }

    public static final class GapsDecoder
        implements Iterable<GapsDecoder>, java.util.Iterator<GapsDecoder>
    {
        public static final int HEADER_SIZE = 4;
        private final HaltStateDecoder parentMessage;
        private DirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int blockLength;

        GapsDecoder(final HaltStateDecoder parentMessage)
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

        public GapsDecoder next()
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
            return 32;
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

        public java.util.Iterator<GapsDecoder> iterator()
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

        public static int bridgeIdentityId()
        {
            return 1;
        }

        public static int bridgeIdentitySinceVersion()
        {
            return 0;
        }

        public static int bridgeIdentityEncodingOffset()
        {
            return 0;
        }

        public static int bridgeIdentityEncodingLength()
        {
            return 8;
        }

        public static String bridgeIdentityMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long bridgeIdentityNullValue()
        {
            return -9223372036854775808L;
        }

        public static long bridgeIdentityMinValue()
        {
            return -9223372036854775807L;
        }

        public static long bridgeIdentityMaxValue()
        {
            return 9223372036854775807L;
        }

        public long bridgeIdentity()
        {
            return buffer.getLong(offset + 0, BYTE_ORDER);
        }


        public static int expectedSeqId()
        {
            return 2;
        }

        public static int expectedSeqSinceVersion()
        {
            return 0;
        }

        public static int expectedSeqEncodingOffset()
        {
            return 8;
        }

        public static int expectedSeqEncodingLength()
        {
            return 8;
        }

        public static String expectedSeqMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long expectedSeqNullValue()
        {
            return -9223372036854775808L;
        }

        public static long expectedSeqMinValue()
        {
            return -9223372036854775807L;
        }

        public static long expectedSeqMaxValue()
        {
            return 9223372036854775807L;
        }

        public long expectedSeq()
        {
            return buffer.getLong(offset + 8, BYTE_ORDER);
        }


        public static int seenSeqId()
        {
            return 3;
        }

        public static int seenSeqSinceVersion()
        {
            return 0;
        }

        public static int seenSeqEncodingOffset()
        {
            return 16;
        }

        public static int seenSeqEncodingLength()
        {
            return 8;
        }

        public static String seenSeqMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long seenSeqNullValue()
        {
            return -9223372036854775808L;
        }

        public static long seenSeqMinValue()
        {
            return -9223372036854775807L;
        }

        public static long seenSeqMaxValue()
        {
            return 9223372036854775807L;
        }

        public long seenSeq()
        {
            return buffer.getLong(offset + 16, BYTE_ORDER);
        }


        public static int logPositionId()
        {
            return 4;
        }

        public static int logPositionSinceVersion()
        {
            return 0;
        }

        public static int logPositionEncodingOffset()
        {
            return 24;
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
            return buffer.getLong(offset + 24, BYTE_ORDER);
        }


        public StringBuilder appendTo(final StringBuilder builder)
        {
            if (null == buffer)
            {
                return builder;
            }

            builder.append('(');
            builder.append("bridgeIdentity=");
            builder.append(this.bridgeIdentity());
            builder.append('|');
            builder.append("expectedSeq=");
            builder.append(this.expectedSeq());
            builder.append('|');
            builder.append("seenSeq=");
            builder.append(this.seenSeq());
            builder.append('|');
            builder.append("logPosition=");
            builder.append(this.logPosition());
            builder.append(')');

            return builder;
        }
        
        public GapsDecoder sbeSkip()
        {

            return this;
        }
    }

    private final ChecksDecoder checks = new ChecksDecoder(this);

    public static long checksDecoderId()
    {
        return 21;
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
        private final HaltStateDecoder parentMessage;
        private DirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int blockLength;

        ChecksDecoder(final HaltStateDecoder parentMessage)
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
            return 32;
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


        public static int feedCursorId()
        {
            return 3;
        }

        public static int feedCursorSinceVersion()
        {
            return 0;
        }

        public static int feedCursorEncodingOffset()
        {
            return 16;
        }

        public static int feedCursorEncodingLength()
        {
            return 8;
        }

        public static String feedCursorMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long feedCursorNullValue()
        {
            return -9223372036854775808L;
        }

        public static long feedCursorMinValue()
        {
            return -9223372036854775807L;
        }

        public static long feedCursorMaxValue()
        {
            return 9223372036854775807L;
        }

        public long feedCursor()
        {
            return buffer.getLong(offset + 16, BYTE_ORDER);
        }


        public static int moneySeqId()
        {
            return 4;
        }

        public static int moneySeqSinceVersion()
        {
            return 0;
        }

        public static int moneySeqEncodingOffset()
        {
            return 24;
        }

        public static int moneySeqEncodingLength()
        {
            return 8;
        }

        public static String moneySeqMetaAttribute(final MetaAttribute metaAttribute)
        {
            if (MetaAttribute.PRESENCE == metaAttribute)
            {
                return "required";
            }

            return "";
        }

        public static long moneySeqNullValue()
        {
            return -9223372036854775808L;
        }

        public static long moneySeqMinValue()
        {
            return -9223372036854775807L;
        }

        public static long moneySeqMaxValue()
        {
            return 9223372036854775807L;
        }

        public long moneySeq()
        {
            return buffer.getLong(offset + 24, BYTE_ORDER);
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
            builder.append('|');
            builder.append("feedCursor=");
            builder.append(this.feedCursor());
            builder.append('|');
            builder.append("moneySeq=");
            builder.append(this.moneySeq());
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

        final HaltStateDecoder decoder = new HaltStateDecoder();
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
        builder.append("[HaltState](sbeTemplateId=");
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
        builder.append("asOfLogPosition=");
        builder.append(this.asOfLogPosition());
        builder.append('|');
        builder.append("gateReasons=");
        final GateReasonsDecoder gateReasons = this.gateReasons();
        if (null != gateReasons)
        {
            gateReasons.appendTo(builder);
        }
        else
        {
            builder.append("null");
        }
        builder.append('|');
        builder.append("feedCursor=");
        builder.append(this.feedCursor());
        builder.append('|');
        builder.append("latchReason=");
        builder.append(this.latchReason());
        builder.append('|');
        builder.append("latchExpectedSeq=");
        builder.append(this.latchExpectedSeq());
        builder.append('|');
        builder.append("latchSeenSeq=");
        builder.append(this.latchSeenSeq());
        builder.append('|');
        builder.append("skipSeq=");
        builder.append(this.skipSeq());
        builder.append('|');
        builder.append("skipTradeId=");
        builder.append(this.skipTradeId());
        builder.append('|');
        builder.append("latchLogPosition=");
        builder.append(this.latchLogPosition());
        builder.append('|');
        builder.append("gapOverflow=");
        builder.append(this.gapOverflow());
        builder.append('|');
        builder.append("overflowExpectedSeq=");
        builder.append(this.overflowExpectedSeq());
        builder.append('|');
        builder.append("overflowSeenSeq=");
        builder.append(this.overflowSeenSeq());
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
        builder.append("matchHead=");
        builder.append(this.matchHead());
        builder.append('|');
        builder.append("moneyAnswered=");
        builder.append(this.moneyAnswered());
        builder.append('|');
        builder.append("behindCause=");
        builder.append(this.behindCause());
        builder.append('|');
        builder.append("unreadHead=");
        builder.append(this.unreadHead());
        builder.append('|');
        builder.append("gaveUpHead=");
        builder.append(this.gaveUpHead());
        builder.append('|');
        builder.append("gaveUpCursor=");
        builder.append(this.gaveUpCursor());
        builder.append('|');
        builder.append("gaveUpAtUs=");
        builder.append(this.gaveUpAtUs());
        builder.append('|');
        builder.append("gaps=[");
        final int gapsOriginalOffset = gaps.offset;
        final int gapsOriginalIndex = gaps.index;
        final GapsDecoder gaps = this.gaps();
        if (gaps.count() > 0)
        {
            while (gaps.hasNext())
            {
                gaps.next().appendTo(builder);
                builder.append(',');
            }
            builder.setLength(builder.length() - 1);
        }
        gaps.offset = gapsOriginalOffset;
        gaps.index = gapsOriginalIndex;
        builder.append(']');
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
    
    public HaltStateDecoder sbeSkip()
    {
        sbeRewind();
        GapsDecoder gaps = this.gaps();
        if (gaps.count() > 0)
        {
            while (gaps.hasNext())
            {
                gaps.next();
                gaps.sbeSkip();
            }
        }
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
