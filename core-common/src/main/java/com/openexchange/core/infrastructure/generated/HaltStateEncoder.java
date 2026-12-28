/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ORIGIN reply to RequestHaltState: the core's state at asOfLogPosition
 */
@SuppressWarnings("all")
public final class HaltStateEncoder
{
    public static final int BLOCK_LENGTH = 131;
    public static final int TEMPLATE_ID = 122;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final HaltStateEncoder parentMessage = this;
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

    public HaltStateEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public HaltStateEncoder wrapAndApplyHeader(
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

    public HaltStateEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder asOfLogPosition(final long value)
    {
        buffer.putLong(offset + 8, value, BYTE_ORDER);
        return this;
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

    private final GateReasonsEncoder gateReasons = new GateReasonsEncoder();

    /**
     * of the global order entry gate; 0 = open
     *
     * @return GateReasonsEncoder : of the global order entry gate; 0 = open
     */
    public GateReasonsEncoder gateReasons()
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

    public HaltStateEncoder feedCursor(final long value)
    {
        buffer.putLong(offset + 20, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder latchReason(final FeedHaltReason value)
    {
        buffer.putByte(offset + 28, (byte)value.value());
        return this;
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

    public HaltStateEncoder latchExpectedSeq(final long value)
    {
        buffer.putLong(offset + 29, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder latchSeenSeq(final long value)
    {
        buffer.putLong(offset + 37, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder skipSeq(final long value)
    {
        buffer.putLong(offset + 45, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder skipTradeId(final long value)
    {
        buffer.putLong(offset + 53, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder latchLogPosition(final long value)
    {
        buffer.putLong(offset + 61, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder gapOverflow(final BoolFlag value)
    {
        buffer.putByte(offset + 69, (byte)value.value());
        return this;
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

    public HaltStateEncoder overflowExpectedSeq(final long value)
    {
        buffer.putLong(offset + 70, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder overflowSeenSeq(final long value)
    {
        buffer.putLong(offset + 78, value, BYTE_ORDER);
        return this;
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

    private final StartCheckPartsEncoder openParts = new StartCheckPartsEncoder();

    /**
     * as in StartCheckState
     *
     * @return StartCheckPartsEncoder : as in StartCheckState
     */
    public StartCheckPartsEncoder openParts()
    {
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

    private final StartCheckPartsEncoder olderParts = new StartCheckPartsEncoder();

    /**
     * as in StartCheckState
     *
     * @return StartCheckPartsEncoder : as in StartCheckState
     */
    public StartCheckPartsEncoder olderParts()
    {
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

    public HaltStateEncoder checksDropped(final BoolFlag value)
    {
        buffer.putByte(offset + 88, (byte)value.value());
        return this;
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

    public HaltStateEncoder matchHead(final long value)
    {
        buffer.putLong(offset + 89, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder moneyAnswered(final BoolFlag value)
    {
        buffer.putByte(offset + 97, (byte)value.value());
        return this;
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

    public HaltStateEncoder behindCause(final CoreBehindCause value)
    {
        buffer.putByte(offset + 98, (byte)value.value());
        return this;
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

    public HaltStateEncoder unreadHead(final long value)
    {
        buffer.putLong(offset + 99, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder gaveUpHead(final long value)
    {
        buffer.putLong(offset + 107, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder gaveUpCursor(final long value)
    {
        buffer.putLong(offset + 115, value, BYTE_ORDER);
        return this;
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

    public HaltStateEncoder gaveUpAtUs(final long value)
    {
        buffer.putLong(offset + 123, value, BYTE_ORDER);
        return this;
    }


    private final GapsEncoder gaps = new GapsEncoder(this);

    public static long gapsId()
    {
        return 20;
    }

    public GapsEncoder gapsCount(final int count)
    {
        gaps.wrap(buffer, count);
        return gaps;
    }

    public static final class GapsEncoder
    {
        public static final int HEADER_SIZE = 4;
        private final HaltStateEncoder parentMessage;
        private MutableDirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int initialLimit;

        GapsEncoder(final HaltStateEncoder parentMessage)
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
            buffer.putShort(limit + 0, (short)32, BYTE_ORDER);
            buffer.putShort(limit + 2, (short)count, BYTE_ORDER);
        }

        public GapsEncoder next()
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
            return 32;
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

        public GapsEncoder bridgeIdentity(final long value)
        {
            buffer.putLong(offset + 0, value, BYTE_ORDER);
            return this;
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

        public GapsEncoder expectedSeq(final long value)
        {
            buffer.putLong(offset + 8, value, BYTE_ORDER);
            return this;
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

        public GapsEncoder seenSeq(final long value)
        {
            buffer.putLong(offset + 16, value, BYTE_ORDER);
            return this;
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

        public GapsEncoder logPosition(final long value)
        {
            buffer.putLong(offset + 24, value, BYTE_ORDER);
            return this;
        }

    }

    private final ChecksEncoder checks = new ChecksEncoder(this);

    public static long checksId()
    {
        return 21;
    }

    public ChecksEncoder checksCount(final int count)
    {
        checks.wrap(buffer, count);
        return checks;
    }

    public static final class ChecksEncoder
    {
        public static final int HEADER_SIZE = 4;
        private final HaltStateEncoder parentMessage;
        private MutableDirectBuffer buffer;
        private int count;
        private int index;
        private int offset;
        private int initialLimit;

        ChecksEncoder(final HaltStateEncoder parentMessage)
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
            buffer.putShort(limit + 0, (short)32, BYTE_ORDER);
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
            return 32;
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

        public ChecksEncoder feedCursor(final long value)
        {
            buffer.putLong(offset + 16, value, BYTE_ORDER);
            return this;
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

        public ChecksEncoder moneySeq(final long value)
        {
            buffer.putLong(offset + 24, value, BYTE_ORDER);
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

        final HaltStateDecoder decoder = new HaltStateDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
