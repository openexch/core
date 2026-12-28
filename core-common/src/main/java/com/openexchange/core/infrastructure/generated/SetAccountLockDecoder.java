/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.DirectBuffer;


/**
 * ADMIN: the whole lock state of one account; both flags FALSE unlocks it. blockWithdrawals refuses withdrawals, blockNewOrders refuses creates and amends, both with ACCOUNT_LOCKED. Deposits and cancels are always taken, resting orders stay and may fill, and a withdrawal accepted before keeps its answer. Taken while the exchange is held. Reply ORIGIN AdminAck{refTemplateId 79}, configVersion = the lockVersion after it: the requestId of the last change with equal values = DUPLICATE, an expectedLockVersion that is not the recorded one = STALE (a late repeat never undoes a newer decision). REJECTED: INVALID (a value outside its enum, a reason without a block or a block without a reason, no requestId), UNKNOWN_USER, REQUEST_ID_PAYLOAD_MISMATCH.
 */
@SuppressWarnings("all")
public final class SetAccountLockDecoder
{
    public static final int BLOCK_LENGTH = 39;
    public static final int TEMPLATE_ID = 79;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final SetAccountLockDecoder parentMessage = this;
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

    public SetAccountLockDecoder wrap(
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

    public SetAccountLockDecoder wrapAndApplyHeader(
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

    public SetAccountLockDecoder sbeRewind()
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


    public static int requestIdHighId()
    {
        return 2;
    }

    public static int requestIdHighSinceVersion()
    {
        return 0;
    }

    public static int requestIdHighEncodingOffset()
    {
        return 8;
    }

    public static int requestIdHighEncodingLength()
    {
        return 8;
    }

    public static String requestIdHighMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long requestIdHighNullValue()
    {
        return -9223372036854775808L;
    }

    public static long requestIdHighMinValue()
    {
        return -9223372036854775807L;
    }

    public static long requestIdHighMaxValue()
    {
        return 9223372036854775807L;
    }

    public long requestIdHigh()
    {
        return buffer.getLong(offset + 8, BYTE_ORDER);
    }


    public static int requestIdLowId()
    {
        return 3;
    }

    public static int requestIdLowSinceVersion()
    {
        return 0;
    }

    public static int requestIdLowEncodingOffset()
    {
        return 16;
    }

    public static int requestIdLowEncodingLength()
    {
        return 8;
    }

    public static String requestIdLowMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long requestIdLowNullValue()
    {
        return -9223372036854775808L;
    }

    public static long requestIdLowMinValue()
    {
        return -9223372036854775807L;
    }

    public static long requestIdLowMaxValue()
    {
        return 9223372036854775807L;
    }

    public long requestIdLow()
    {
        return buffer.getLong(offset + 16, BYTE_ORDER);
    }


    public static int userIdId()
    {
        return 4;
    }

    public static int userIdSinceVersion()
    {
        return 0;
    }

    public static int userIdEncodingOffset()
    {
        return 24;
    }

    public static int userIdEncodingLength()
    {
        return 8;
    }

    public static String userIdMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long userIdNullValue()
    {
        return -9223372036854775808L;
    }

    public static long userIdMinValue()
    {
        return -9223372036854775807L;
    }

    public static long userIdMaxValue()
    {
        return 9223372036854775807L;
    }

    public long userId()
    {
        return buffer.getLong(offset + 24, BYTE_ORDER);
    }


    public static int expectedLockVersionId()
    {
        return 5;
    }

    public static int expectedLockVersionSinceVersion()
    {
        return 0;
    }

    public static int expectedLockVersionEncodingOffset()
    {
        return 32;
    }

    public static int expectedLockVersionEncodingLength()
    {
        return 4;
    }

    public static String expectedLockVersionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long expectedLockVersionNullValue()
    {
        return 4294967295L;
    }

    public static long expectedLockVersionMinValue()
    {
        return 0L;
    }

    public static long expectedLockVersionMaxValue()
    {
        return 4294967294L;
    }

    public long expectedLockVersion()
    {
        return (buffer.getInt(offset + 32, BYTE_ORDER) & 0xFFFF_FFFFL);
    }


    public static int blockWithdrawalsId()
    {
        return 6;
    }

    public static int blockWithdrawalsSinceVersion()
    {
        return 0;
    }

    public static int blockWithdrawalsEncodingOffset()
    {
        return 36;
    }

    public static int blockWithdrawalsEncodingLength()
    {
        return 1;
    }

    public static String blockWithdrawalsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short blockWithdrawalsRaw()
    {
        return ((short)(buffer.getByte(offset + 36) & 0xFF));
    }

    public BoolFlag blockWithdrawals()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 36) & 0xFF)));
    }


    public static int blockNewOrdersId()
    {
        return 7;
    }

    public static int blockNewOrdersSinceVersion()
    {
        return 0;
    }

    public static int blockNewOrdersEncodingOffset()
    {
        return 37;
    }

    public static int blockNewOrdersEncodingLength()
    {
        return 1;
    }

    public static String blockNewOrdersMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short blockNewOrdersRaw()
    {
        return ((short)(buffer.getByte(offset + 37) & 0xFF));
    }

    public BoolFlag blockNewOrders()
    {
        return BoolFlag.get(((short)(buffer.getByte(offset + 37) & 0xFF)));
    }


    public static int reasonId()
    {
        return 8;
    }

    public static int reasonSinceVersion()
    {
        return 15;
    }

    public static int reasonEncodingOffset()
    {
        return 38;
    }

    public static int reasonEncodingLength()
    {
        return 1;
    }

    public static String reasonMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public short reasonRaw()
    {
        if (parentMessage.actingVersion < 15)
        {
            return (short)255;
        }

        return ((short)(buffer.getByte(offset + 38) & 0xFF));
    }

    public AccountLockReason reason()
    {
        if (parentMessage.actingVersion < 15)
        {
            return AccountLockReason.NULL_VAL;
        }

        return AccountLockReason.get(((short)(buffer.getByte(offset + 38) & 0xFF)));
    }


    public String toString()
    {
        if (null == buffer)
        {
            return "";
        }

        final SetAccountLockDecoder decoder = new SetAccountLockDecoder();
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
        builder.append("[SetAccountLock](sbeTemplateId=");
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
        builder.append("requestIdHigh=");
        builder.append(this.requestIdHigh());
        builder.append('|');
        builder.append("requestIdLow=");
        builder.append(this.requestIdLow());
        builder.append('|');
        builder.append("userId=");
        builder.append(this.userId());
        builder.append('|');
        builder.append("expectedLockVersion=");
        builder.append(this.expectedLockVersion());
        builder.append('|');
        builder.append("blockWithdrawals=");
        builder.append(this.blockWithdrawals());
        builder.append('|');
        builder.append("blockNewOrders=");
        builder.append(this.blockNewOrders());
        builder.append('|');
        builder.append("reason=");
        builder.append(this.reason());

        limit(originalLimit);

        return builder;
    }
    
    public SetAccountLockDecoder sbeSkip()
    {
        sbeRewind();

        return this;
    }
}
