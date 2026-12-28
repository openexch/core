/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * BROADCAST control (correlationId 0) at a hold, its lift, a seal, and when missing changes while held; ORIGIN reply to RequestExchangeHold.
 */
@SuppressWarnings("all")
public final class ExchangeHoldStateDecoder
{
    public static final int BLOCK_LENGTH = 289;
    public static final int TEMPLATE_ID = 124;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ExchangeHoldStateDecoder parentMessage = this;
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

    public ExchangeHoldStateDecoder wrap(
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

    public ExchangeHoldStateDecoder wrapAndApplyHeader(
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

    public ExchangeHoldStateDecoder sbeRewind()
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

    public short stateRaw()
    {
        if (parentMessage.actingVersion < 15)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 8) & 0xFF));
    }

    public ExchangeState state()
    {
        if (parentMessage.actingVersion < 15)
        {
            return ExchangeState.NULL_VAL;
        }

        return ExchangeState.get(((short)(buffer.getByte(offset + 8) & 0xFF)));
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


    public byte restoreId(final int index)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        if (parentMessage.actingVersion < 15)
        {
            return (byte)0;
        }

        final int pos = offset + 9 + (index * 1);

        return buffer.getByte(pos);
    }


    public static String restoreIdCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public int getRestoreId(final byte[] dst, final int dstOffset)
    {
        final int length = 64;
        if (dstOffset < 0 || dstOffset > (dst.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + dstOffset);
        }

        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        buffer.getBytes(offset + 9, dst, dstOffset, length);

        return length;
    }

    public String restoreId()
    {
        if (parentMessage.actingVersion < 15)
        {
            return "";
        }

        final byte[] dst = new byte[64];
        buffer.getBytes(offset + 9, dst, 0, 64);

        int end = 0;
        for (; end < 64 && dst[end] != 0; ++end);

        return new String(dst, 0, end, java.nio.charset.StandardCharsets.US_ASCII);
    }


    public int getRestoreId(final Appendable value)
    {
        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        for (int i = 0; i < 64; ++i)
        {
            final int c = buffer.getByte(offset + 9 + i) & 0xFF;
            if (c == 0)
            {
                return i;
            }

            try
            {
                value.append(c > 127 ? '?' : (char)c);
            }
            catch (final java.io.IOException ex)
            {
                throw new java.io.UncheckedIOException(ex);
            }
        }

        return 64;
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


    public byte lastLiftedRestoreId(final int index)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        if (parentMessage.actingVersion < 15)
        {
            return (byte)0;
        }

        final int pos = offset + 73 + (index * 1);

        return buffer.getByte(pos);
    }


    public static String lastLiftedRestoreIdCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public int getLastLiftedRestoreId(final byte[] dst, final int dstOffset)
    {
        final int length = 64;
        if (dstOffset < 0 || dstOffset > (dst.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + dstOffset);
        }

        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        buffer.getBytes(offset + 73, dst, dstOffset, length);

        return length;
    }

    public String lastLiftedRestoreId()
    {
        if (parentMessage.actingVersion < 15)
        {
            return "";
        }

        final byte[] dst = new byte[64];
        buffer.getBytes(offset + 73, dst, 0, 64);

        int end = 0;
        for (; end < 64 && dst[end] != 0; ++end);

        return new String(dst, 0, end, java.nio.charset.StandardCharsets.US_ASCII);
    }


    public int getLastLiftedRestoreId(final Appendable value)
    {
        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        for (int i = 0; i < 64; ++i)
        {
            final int c = buffer.getByte(offset + 73 + i) & 0xFF;
            if (c == 0)
            {
                return i;
            }

            try
            {
                value.append(c > 127 ? '?' : (char)c);
            }
            catch (final java.io.IOException ex)
            {
                throw new java.io.UncheckedIOException(ex);
            }
        }

        return 64;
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


    public byte successorBranch(final int index)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        if (parentMessage.actingVersion < 15)
        {
            return (byte)0;
        }

        final int pos = offset + 137 + (index * 1);

        return buffer.getByte(pos);
    }


    public static String successorBranchCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public int getSuccessorBranch(final byte[] dst, final int dstOffset)
    {
        final int length = 64;
        if (dstOffset < 0 || dstOffset > (dst.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + dstOffset);
        }

        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        buffer.getBytes(offset + 137, dst, dstOffset, length);

        return length;
    }

    public String successorBranch()
    {
        if (parentMessage.actingVersion < 15)
        {
            return "";
        }

        final byte[] dst = new byte[64];
        buffer.getBytes(offset + 137, dst, 0, 64);

        int end = 0;
        for (; end < 64 && dst[end] != 0; ++end);

        return new String(dst, 0, end, java.nio.charset.StandardCharsets.US_ASCII);
    }


    public int getSuccessorBranch(final Appendable value)
    {
        if (parentMessage.actingVersion < 15)
        {
            return 0;
        }

        for (int i = 0; i < 64; ++i)
        {
            final int c = buffer.getByte(offset + 137 + i) & 0xFF;
            if (c == 0)
            {
                return i;
            }

            try
            {
                value.append(c > 127 ? '?' : (char)c);
            }
            catch (final java.io.IOException ex)
            {
                throw new java.io.UncheckedIOException(ex);
            }
        }

        return 64;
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

    public long heldAtUs()
    {
        return buffer.getLong(offset + 201, BYTE_ORDER);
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

    public long heldLogPosition()
    {
        return buffer.getLong(offset + 209, BYTE_ORDER);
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

    public long heldMoneySeq()
    {
        return buffer.getLong(offset + 217, BYTE_ORDER);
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

    public long sealedAtUs()
    {
        return buffer.getLong(offset + 225, BYTE_ORDER);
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

    public long sealedLogPosition()
    {
        return buffer.getLong(offset + 233, BYTE_ORDER);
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

    public long sealedMoneySeq()
    {
        return buffer.getLong(offset + 241, BYTE_ORDER);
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

    public long moneySeq()
    {
        return buffer.getLong(offset + 249, BYTE_ORDER);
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

    public long feedCursor()
    {
        return buffer.getLong(offset + 257, BYTE_ORDER);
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

    public int pendingCommands()
    {
        return buffer.getInt(offset + 265, BYTE_ORDER);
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

    public int pendingReleases()
    {
        return buffer.getInt(offset + 269, BYTE_ORDER);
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

    private final ExchangeMissingDecoder missing = new ExchangeMissingDecoder();

    /**
     * now; judged in every state
     *
     * @return ExchangeMissingDecoder : now; judged in every state
     */
    public ExchangeMissingDecoder missing()
    {
        if (parentMessage.actingVersion < 15)
        {
            return null;
        }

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

    private final ExchangeMissingDecoder acceptedMissing = new ExchangeMissingDecoder();

    /**
     * what the seal accepted; 0 unless SEALED
     *
     * @return ExchangeMissingDecoder : what the seal accepted; 0 unless SEALED
     */
    public ExchangeMissingDecoder acceptedMissing()
    {
        if (parentMessage.actingVersion < 15)
        {
            return null;
        }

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

    public long asOfLogPosition()
    {
        return buffer.getLong(offset + 281, BYTE_ORDER);
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final ExchangeHoldStateDecoder decoder = new ExchangeHoldStateDecoder();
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
        builder.append("[ExchangeHoldState](sbeTemplateId=");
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
        builder.append("state=");
        builder.append(this.state());
        builder.append('|');
        builder.append("restoreId=");
        for (int i = 0; i < restoreIdLength() && this.restoreId(i) > 0; i++)
        {
            builder.append((char)this.restoreId(i));
        }
        builder.append('|');
        builder.append("lastLiftedRestoreId=");
        for (int i = 0; i < lastLiftedRestoreIdLength() && this.lastLiftedRestoreId(i) > 0; i++)
        {
            builder.append((char)this.lastLiftedRestoreId(i));
        }
        builder.append('|');
        builder.append("successorBranch=");
        for (int i = 0; i < successorBranchLength() && this.successorBranch(i) > 0; i++)
        {
            builder.append((char)this.successorBranch(i));
        }
        builder.append('|');
        builder.append("heldAtUs=");
        builder.append(this.heldAtUs());
        builder.append('|');
        builder.append("heldLogPosition=");
        builder.append(this.heldLogPosition());
        builder.append('|');
        builder.append("heldMoneySeq=");
        builder.append(this.heldMoneySeq());
        builder.append('|');
        builder.append("sealedAtUs=");
        builder.append(this.sealedAtUs());
        builder.append('|');
        builder.append("sealedLogPosition=");
        builder.append(this.sealedLogPosition());
        builder.append('|');
        builder.append("sealedMoneySeq=");
        builder.append(this.sealedMoneySeq());
        builder.append('|');
        builder.append("moneySeq=");
        builder.append(this.moneySeq());
        builder.append('|');
        builder.append("feedCursor=");
        builder.append(this.feedCursor());
        builder.append('|');
        builder.append("pendingCommands=");
        builder.append(this.pendingCommands());
        builder.append('|');
        builder.append("pendingReleases=");
        builder.append(this.pendingReleases());
        builder.append('|');
        builder.append("missing=");
        final ExchangeMissingDecoder missing = this.missing();
        if (null != missing)
        {
            missing.appendTo(builder);
        }
        else
        {
            builder.append("null");
        }
        builder.append('|');
        builder.append("acceptedMissing=");
        final ExchangeMissingDecoder acceptedMissing = this.acceptedMissing();
        if (null != acceptedMissing)
        {
            acceptedMissing.appendTo(builder);
        }
        else
        {
            builder.append("null");
        }
        builder.append('|');
        builder.append("asOfLogPosition=");
        builder.append(this.asOfLogPosition());

        limit(originalLimit);

        return builder;
    }
    
    public ExchangeHoldStateDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
