/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ADMIN: closes a held exchange for good. No command leaves this state, and no entry changes a balance, an order or the money journal after it. Reply ORIGIN AdminAck{refTemplateId 88}: a repeat with equal values is DUPLICATE. REJECTED: HOLD_MISMATCH, INVALID (successorBranch), MONEY_MOVED, SEAL_NOT_READY, judged in this order.
 */
@SuppressWarnings("all")
public final class ExchangeSealEncoder
{
    public static final int BLOCK_LENGTH = 148;
    public static final int TEMPLATE_ID = 88;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ExchangeSealEncoder parentMessage = this;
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

    public ExchangeSealEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public ExchangeSealEncoder wrapAndApplyHeader(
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

    public ExchangeSealEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
    }


    public static int restoreIdId()
    {
        return 2;
    }

    public static int restoreIdSinceVersion()
    {
        return 15;
    }

    public static int restoreIdEncodingOffset()
    {
        return 8;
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


    public ExchangeSealEncoder restoreId(final int index, final byte value)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 8 + (index * 1);
        buffer.putByte(pos, value);

        return this;
    }

    public static String restoreIdCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public ExchangeSealEncoder putRestoreId(final byte[] src, final int srcOffset)
    {
        final int length = 64;
        if (srcOffset < 0 || srcOffset > (src.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
        }

        buffer.putBytes(offset + 8, src, srcOffset, length);

        return this;
    }

    public ExchangeSealEncoder restoreId(final String src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 8, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 8 + start, (byte)0);
        }

        return this;
    }

    public ExchangeSealEncoder restoreId(final CharSequence src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 8, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 8 + start, (byte)0);
        }

        return this;
    }

    public static int successorBranchId()
    {
        return 3;
    }

    public static int successorBranchSinceVersion()
    {
        return 15;
    }

    public static int successorBranchEncodingOffset()
    {
        return 72;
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


    public ExchangeSealEncoder successorBranch(final int index, final byte value)
    {
        if (index < 0 || index >= 64)
        {
            throw new IndexOutOfBoundsException("index out of range: index=" + index);
        }

        final int pos = offset + 72 + (index * 1);
        buffer.putByte(pos, value);

        return this;
    }

    public static String successorBranchCharacterEncoding()
    {
        return java.nio.charset.StandardCharsets.US_ASCII.name();
    }

    public ExchangeSealEncoder putSuccessorBranch(final byte[] src, final int srcOffset)
    {
        final int length = 64;
        if (srcOffset < 0 || srcOffset > (src.length - length))
        {
            throw new IndexOutOfBoundsException("Copy will go out of range: offset=" + srcOffset);
        }

        buffer.putBytes(offset + 72, src, srcOffset, length);

        return this;
    }

    public ExchangeSealEncoder successorBranch(final String src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("String too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 72, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 72 + start, (byte)0);
        }

        return this;
    }

    public ExchangeSealEncoder successorBranch(final CharSequence src)
    {
        final int length = 64;
        final int srcLength = null == src ? 0 : src.length();
        if (srcLength > length)
        {
            throw new IndexOutOfBoundsException("CharSequence too large for copy: byte length=" + srcLength);
        }

        buffer.putStringWithoutLengthAscii(offset + 72, src);

        for (int start = srcLength; start < length; ++start)
        {
            buffer.putByte(offset + 72 + start, (byte)0);
        }

        return this;
    }

    public static int expectedMoneySeqId()
    {
        return 4;
    }

    public static int expectedMoneySeqSinceVersion()
    {
        return 0;
    }

    public static int expectedMoneySeqEncodingOffset()
    {
        return 136;
    }

    public static int expectedMoneySeqEncodingLength()
    {
        return 8;
    }

    public static String expectedMoneySeqMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long expectedMoneySeqNullValue()
    {
        return -9223372036854775808L;
    }

    public static long expectedMoneySeqMinValue()
    {
        return -9223372036854775807L;
    }

    public static long expectedMoneySeqMaxValue()
    {
        return 9223372036854775807L;
    }

    public ExchangeSealEncoder expectedMoneySeq(final long value)
    {
        buffer.putLong(offset + 136, value, BYTE_ORDER);
        return this;
    }


    public static int acceptedMissingId()
    {
        return 5;
    }

    public static int acceptedMissingSinceVersion()
    {
        return 15;
    }

    public static int acceptedMissingEncodingOffset()
    {
        return 144;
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
     * must equal what is missing, bit for bit; 0 for a complete end
     *
     * @return ExchangeMissingEncoder : must equal what is missing, bit for bit; 0 for a complete end
     */
    public ExchangeMissingEncoder acceptedMissing()
    {
        acceptedMissing.wrap(buffer, offset + 144);
        return acceptedMissing;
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

        final ExchangeSealDecoder decoder = new ExchangeSealDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
