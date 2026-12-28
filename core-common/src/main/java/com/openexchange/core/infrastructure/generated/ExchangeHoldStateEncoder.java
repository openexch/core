/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * BROADCAST control (correlationId 0) at a hold, its lift, a seal, and when missing changes while held; ORIGIN reply to RequestExchangeHold.
 */
@SuppressWarnings("all")
public final class ExchangeHoldStateEncoder
{
    public static final int BLOCK_LENGTH = 289;
    public static final int TEMPLATE_ID = 124;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ExchangeHoldStateEncoder parentMessage = this;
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

    public ExchangeHoldStateEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public ExchangeHoldStateEncoder wrapAndApplyHeader(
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

    public ExchangeHoldStateEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
    }


    public static int stateId()
    {
        return 2;
    }

    public static int stateSinceVersion()
    {
        return 15;
    }

    public static int stateEncodingOffset()
    {
        return 8;
    }

    public static int stateEncodingLength()
    {
        return 1;
    }

    public static String stateMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public ExchangeHoldStateEncoder state(final ExchangeState value)
    {
        buffer.putByte(offset + 8, (byte)value.value());
        return this;
    }

    public static int restoreIdId()
    {
        return 3;
    }

    public static int restoreIdSinceVersion()
    {
        return 15;
    }

    public static int restoreIdEncodingOffset()
    {
        return 9;
    }

    public static int restoreIdEncodingLength()
    {
        return 64;
    }

    public static String restoreIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static byte restoreIdNullValue()
    {
        return (byte)0;
    }

    public static byte restoreIdMinValue()
    {
        return (byte)32;
    }

    public static byte restoreIdMaxValue()
    {
        return (byte)126;
    }

    public static int restoreIdLength()
    {
        return 64;
    }


    public ExchangeHoldStateEncoder restoreId(final int index, final byte value)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 9 + (index * 1);
        buffer.putByte(pos, value);

        return this;
    }

    public static String restoreIdCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public ExchangeHoldStateEncoder putRestoreId(final byte[] src, final int srcOffset)
    {
        final int length = 64;
        if (srcOffset < 0 || srcOffset > (src.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
        }

        buffer.putBytes(offset + 9, src, srcOffset, length);

        return this;
    }

    public ExchangeHoldStateEncoder restoreId(final String src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 9, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 9 + start, (byte)0);
        }

        return this;
    }

    public ExchangeHoldStateEncoder restoreId(final CharSequence src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 9, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 9 + start, (byte)0);
        }

        return this;
    }

    public static int lastLiftedRestoreIdId()
    {
        return 4;
    }

    public static int lastLiftedRestoreIdSinceVersion()
    {
        return 15;
    }

    public static int lastLiftedRestoreIdEncodingOffset()
    {
        return 73;
    }

    public static int lastLiftedRestoreIdEncodingLength()
    {
        return 64;
    }

    public static String lastLiftedRestoreIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static byte lastLiftedRestoreIdNullValue()
    {
        return (byte)0;
    }

    public static byte lastLiftedRestoreIdMinValue()
    {
        return (byte)32;
    }

    public static byte lastLiftedRestoreIdMaxValue()
    {
        return (byte)126;
    }

    public static int lastLiftedRestoreIdLength()
    {
        return 64;
    }


    public ExchangeHoldStateEncoder lastLiftedRestoreId(final int index, final byte value)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 73 + (index * 1);
        buffer.putByte(pos, value);

        return this;
    }

    public static String lastLiftedRestoreIdCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public ExchangeHoldStateEncoder putLastLiftedRestoreId(final byte[] src, final int srcOffset)
    {
        final int length = 64;
        if (srcOffset < 0 || srcOffset > (src.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
        }

        buffer.putBytes(offset + 73, src, srcOffset, length);

        return this;
    }

    public ExchangeHoldStateEncoder lastLiftedRestoreId(final String src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 73, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 73 + start, (byte)0);
        }

        return this;
    }

    public ExchangeHoldStateEncoder lastLiftedRestoreId(final CharSequence src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 73, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 73 + start, (byte)0);
        }

        return this;
    }

    public static int successorBranchId()
    {
        return 5;
    }

    public static int successorBranchSinceVersion()
    {
        return 15;
    }

    public static int successorBranchEncodingOffset()
    {
        return 137;
    }

    public static int successorBranchEncodingLength()
    {
        return 64;
    }

    public static String successorBranchMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static byte successorBranchNullValue()
    {
        return (byte)0;
    }

    public static byte successorBranchMinValue()
    {
        return (byte)32;
    }

    public static byte successorBranchMaxValue()
    {
        return (byte)126;
    }

    public static int successorBranchLength()
    {
        return 64;
    }


    public ExchangeHoldStateEncoder successorBranch(final int index, final byte value)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 137 + (index * 1);
        buffer.putByte(pos, value);

        return this;
    }

    public static String successorBranchCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public ExchangeHoldStateEncoder putSuccessorBranch(final byte[] src, final int srcOffset)
    {
        final int length = 64;
        if (srcOffset < 0 || srcOffset > (src.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
        }

        buffer.putBytes(offset + 137, src, srcOffset, length);

        return this;
    }

    public ExchangeHoldStateEncoder successorBranch(final String src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 137, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 137 + start, (byte)0);
        }

        return this;
    }

    public ExchangeHoldStateEncoder successorBranch(final CharSequence src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 137, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 137 + start, (byte)0);
        }

        return this;
    }

    public static int heldAtUsId()
    {
        return 6;
    }

    public static int heldAtUsSinceVersion()
    {
        return 0;
    }

    public static int heldAtUsEncodingOffset()
    {
        return 201;
    }

    public static int heldAtUsEncodingLength()
    {
        return 8;
    }

    public static String heldAtUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long heldAtUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long heldAtUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long heldAtUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeHoldStateEncoder heldAtUs(final long value)
    {
        buffer.putLong(offset + 201, value, BYTE_ORDER);
        return this;
    }


    public static int heldLogPositionId()
    {
        return 7;
    }

    public static int heldLogPositionSinceVersion()
    {
        return 0;
    }

    public static int heldLogPositionEncodingOffset()
    {
        return 209;
    }

    public static int heldLogPositionEncodingLength()
    {
        return 8;
    }

    public static String heldLogPositionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long heldLogPositionNullValue()
    {
        return -9223372036854775808L;
    }

    public static long heldLogPositionMinValue()
    {
        return -9223372036854775807L;
    }

    public static long heldLogPositionMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeHoldStateEncoder heldLogPosition(final long value)
    {
        buffer.putLong(offset + 209, value, BYTE_ORDER);
        return this;
    }


    public static int heldMoneySeqId()
    {
        return 8;
    }

    public static int heldMoneySeqSinceVersion()
    {
        return 0;
    }

    public static int heldMoneySeqEncodingOffset()
    {
        return 217;
    }

    public static int heldMoneySeqEncodingLength()
    {
        return 8;
    }

    public static String heldMoneySeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long heldMoneySeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long heldMoneySeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long heldMoneySeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeHoldStateEncoder heldMoneySeq(final long value)
    {
        buffer.putLong(offset + 217, value, BYTE_ORDER);
        return this;
    }


    public static int sealedAtUsId()
    {
        return 9;
    }

    public static int sealedAtUsSinceVersion()
    {
        return 0;
    }

    public static int sealedAtUsEncodingOffset()
    {
        return 225;
    }

    public static int sealedAtUsEncodingLength()
    {
        return 8;
    }

    public static String sealedAtUsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long sealedAtUsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long sealedAtUsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long sealedAtUsMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeHoldStateEncoder sealedAtUs(final long value)
    {
        buffer.putLong(offset + 225, value, BYTE_ORDER);
        return this;
    }


    public static int sealedLogPositionId()
    {
        return 10;
    }

    public static int sealedLogPositionSinceVersion()
    {
        return 0;
    }

    public static int sealedLogPositionEncodingOffset()
    {
        return 233;
    }

    public static int sealedLogPositionEncodingLength()
    {
        return 8;
    }

    public static String sealedLogPositionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long sealedLogPositionNullValue()
    {
        return -9223372036854775808L;
    }

    public static long sealedLogPositionMinValue()
    {
        return -9223372036854775807L;
    }

    public static long sealedLogPositionMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeHoldStateEncoder sealedLogPosition(final long value)
    {
        buffer.putLong(offset + 233, value, BYTE_ORDER);
        return this;
    }


    public static int sealedMoneySeqId()
    {
        return 11;
    }

    public static int sealedMoneySeqSinceVersion()
    {
        return 0;
    }

    public static int sealedMoneySeqEncodingOffset()
    {
        return 241;
    }

    public static int sealedMoneySeqEncodingLength()
    {
        return 8;
    }

    public static String sealedMoneySeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long sealedMoneySeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long sealedMoneySeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long sealedMoneySeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeHoldStateEncoder sealedMoneySeq(final long value)
    {
        buffer.putLong(offset + 241, value, BYTE_ORDER);
        return this;
    }


    public static int moneySeqId()
    {
        return 12;
    }

    public static int moneySeqSinceVersion()
    {
        return 0;
    }

    public static int moneySeqEncodingOffset()
    {
        return 249;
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

    public ExchangeHoldStateEncoder moneySeq(final long value)
    {
        buffer.putLong(offset + 249, value, BYTE_ORDER);
        return this;
    }


    public static int feedCursorId()
    {
        return 13;
    }

    public static int feedCursorSinceVersion()
    {
        return 0;
    }

    public static int feedCursorEncodingOffset()
    {
        return 257;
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

    public ExchangeHoldStateEncoder feedCursor(final long value)
    {
        buffer.putLong(offset + 257, value, BYTE_ORDER);
        return this;
    }


    public static int pendingCommandsId()
    {
        return 14;
    }

    public static int pendingCommandsSinceVersion()
    {
        return 0;
    }

    public static int pendingCommandsEncodingOffset()
    {
        return 265;
    }

    public static int pendingCommandsEncodingLength()
    {
        return 4;
    }

    public static String pendingCommandsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int pendingCommandsNullValue()
    {
        return -2147483648;
    }

    public static int pendingCommandsMinValue()
    {
        return -2147483647;
    }

    public static int pendingCommandsMaxValue()
    {
        return 2147483647;
    }

    public ExchangeHoldStateEncoder pendingCommands(final int value)
    {
        buffer.putInt(offset + 265, value, BYTE_ORDER);
        return this;
    }


    public static int pendingReleasesId()
    {
        return 15;
    }

    public static int pendingReleasesSinceVersion()
    {
        return 0;
    }

    public static int pendingReleasesEncodingOffset()
    {
        return 269;
    }

    public static int pendingReleasesEncodingLength()
    {
        return 4;
    }

    public static String pendingReleasesMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int pendingReleasesNullValue()
    {
        return -2147483648;
    }

    public static int pendingReleasesMinValue()
    {
        return -2147483647;
    }

    public static int pendingReleasesMaxValue()
    {
        return 2147483647;
    }

    public ExchangeHoldStateEncoder pendingReleases(final int value)
    {
        buffer.putInt(offset + 269, value, BYTE_ORDER);
        return this;
    }


    public static int missingId()
    {
        return 16;
    }

    public static int missingSinceVersion()
    {
        return 15;
    }

    public static int missingEncodingOffset()
    {
        return 273;
    }

    public static int missingEncodingLength()
    {
        return 4;
    }

    public static String missingMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    private final ExchangeMissingEncoder missing = new ExchangeMissingEncoder();

    /**
     * now; judged in every state
     *
     * @return ExchangeMissingEncoder : now; judged in every state
     */
    public ExchangeMissingEncoder missing()
    {
        missing.wrap(buffer, offset + 273);
        return missing;
    }

    public static int acceptedMissingId()
    {
        return 17;
    }

    public static int acceptedMissingSinceVersion()
    {
        return 15;
    }

    public static int acceptedMissingEncodingOffset()
    {
        return 277;
    }

    public static int acceptedMissingEncodingLength()
    {
        return 4;
    }

    public static String acceptedMissingMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    private final ExchangeMissingEncoder acceptedMissing = new ExchangeMissingEncoder();

    /**
     * what the seal accepted; 0 unless SEALED
     *
     * @return ExchangeMissingEncoder : what the seal accepted; 0 unless SEALED
     */
    public ExchangeMissingEncoder acceptedMissing()
    {
        acceptedMissing.wrap(buffer, offset + 277);
        return acceptedMissing;
    }

    public static int asOfLogPositionId()
    {
        return 18;
    }

    public static int asOfLogPositionSinceVersion()
    {
        return 0;
    }

    public static int asOfLogPositionEncodingOffset()
    {
        return 281;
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

    public ExchangeHoldStateEncoder asOfLogPosition(final long value)
    {
        buffer.putLong(offset + 281, value, BYTE_ORDER);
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

        final ExchangeHoldStateDecoder decoder = new ExchangeHoldStateDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
