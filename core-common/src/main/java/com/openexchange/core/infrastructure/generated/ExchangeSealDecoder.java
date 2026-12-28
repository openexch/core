/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN: closes a held exchange for good. No command leaves this state, and no entry changes a balance, an order or the money journal after it. Reply ORIGIN AdminAck{refTemplateId 88}: a repeat with equal values is DUPLICATE. REJECTED: HOLD_MISMATCH, INVALID (successorBranch), MONEY_MOVED, SEAL_NOT_READY, judged in this order.
 */
@SuppressWarnings("all")
public final class ExchangeSealDecoder
{
    public static final int BLOCK_LENGTH = 148;
    public static final int TEMPLATE_ID = 88;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final ExchangeSealDecoder parentMessage = this;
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

    public ExchangeSealDecoder wrap(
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

    public ExchangeSealDecoder wrapAndApplyHeader(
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

    public ExchangeSealDecoder sbeRewind()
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

        final int pos = offset + 8 + (index * 1);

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

        buffer.getBytes(offset + 8, dst, dstOffset, length);

        return length;
    }

    public String restoreId()
    {
        if (parentMessage.actingVersion < 15)
        {
            return "";
        }

        final byte[] dst = new byte[64];
        buffer.getBytes(offset + 8, dst, 0, 64);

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
            final int c = buffer.getByte(offset + 8 + i) & 0xFF;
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

        final int pos = offset + 72 + (index * 1);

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

        buffer.getBytes(offset + 72, dst, dstOffset, length);

        return length;
    }

    public String successorBranch()
    {
        if (parentMessage.actingVersion < 15)
        {
            return "";
        }

        final byte[] dst = new byte[64];
        buffer.getBytes(offset + 72, dst, 0, 64);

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
            final int c = buffer.getByte(offset + 72 + i) & 0xFF;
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

    public long expectedMoneySeq()
    {
        return buffer.getLong(offset + 136, BYTE_ORDER);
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

    private final ExchangeMissingDecoder acceptedMissing = new ExchangeMissingDecoder();

    /**
     * must equal what is missing, bit for bit; 0 for a complete end
     *
     * @return ExchangeMissingDecoder : must equal what is missing, bit for bit; 0 for a complete end
     */
    public ExchangeMissingDecoder acceptedMissing()
    {
        if (parentMessage.actingVersion < 15)
        {
            return null;
        }

        acceptedMissing.wrap(buffer, offset + 144);
        return acceptedMissing;
    }

    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final ExchangeSealDecoder decoder = new ExchangeSealDecoder();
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
        builder.append("[ExchangeSeal](sbeTemplateId=");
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
        builder.append("restoreId=");
        for (int i = 0; i < restoreIdLength() && this.restoreId(i) > 0; i++)
        {
            builder.append((char)this.restoreId(i));
        }
        builder.append('|');
        builder.append("successorBranch=");
        for (int i = 0; i < successorBranchLength() && this.successorBranch(i) > 0; i++)
        {
            builder.append((char)this.successorBranch(i));
        }
        builder.append('|');
        builder.append("expectedMoneySeq=");
        builder.append(this.expectedMoneySeq());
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

        limit(originalLimit);

        return builder;
    }
    
    public ExchangeSealDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
