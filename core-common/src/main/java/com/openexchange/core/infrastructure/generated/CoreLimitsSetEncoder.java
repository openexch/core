/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

import org.agrona.MutableDirectBuffer;


/**
 * ADMIN: the core limits record, replicated and snapshotted, monotonic configVersion (equal version and equal values = DUPLICATE, a version at or below the recorded one = STALE). orderRequestTtlMs: how long the decision on an order request (create, cancel, amend, quarantine exit) is remembered under its requestId; moneyRequestTtlMs: the same for a deposit or a withdrawal. Both are cluster time and apply to decisions recorded after this record. At the end of its time a requestId is new again; the time in which the exchange was held or the cluster had no leader does not count. orderEventRingCapacity: events kept for RequestOrderEvents; a smaller ring keeps the newest events at the apply, 0 switches replay off. maxRememberedRequests: requests of all users and of both kinds the engine remembers at once; applies at once and forgets nothing early. At it CreateOrder, and an AmendOrder that does not only reduce, are TOO_MANY_PENDING_REQUESTS, and nothing is recorded for them; CancelOrder, a reducing AmendOrder, Deposit and Withdraw have a reserve of a quarter of it on top. maxUsers: user ids with an account, which is never removed; at it the first Deposit of a new user is TOO_MANY_USERS, nothing is booked or recorded, and the sender of the request holds the money and sends it again. No request of an existing user is refused by it. maxOpenOrders: open orders of all users, each counted once from its create until it has ended and the matching engine has confirmed its release (armed stops, icebergs, orders waiting for the matching engine, for a cancel or in quarantine included); at it only CreateOrder is TOO_MANY_OPEN_ORDERS, and it ends nothing. Both apply at once and may be raised at any time. Between the first record and the first ADMIN OPEN of the global gate a further record may only raise the three bounds: one that lowers a bound or changes a time or the ring is REJECTED reason GATE_CLOSED. While the exchange is held the same records pass, so that a full one gets room before the lift, and any other is REJECTED reason EXCHANGE_HELD; a sealed exchange takes none (EXCHANGE_SEALED). A value below the number there is is REJECTED reason LIMIT_BELOW_USE. orderRequestTtlMs outside 10000 to 900000, moneyRequestTtlMs outside 60000 to 86400000, maxRememberedRequests outside 1000 to 16000000, maxUsers outside 1 to 10000000, maxOpenOrders outside 1 to 5000000 (these three have no default: a record without one is refused), a negative orderEventRingCapacity, or one above 11184810 (the most one snapshot section's 32-bit length field can describe; this bounds that field only and does not mean an image holding that many events can be written) is REJECTED reason INVALID. Genesis record: version 0, 60000 ms, 900000 ms, 65536 and none of the three bounds: until a CoreLimitsSet is recorded every Deposit is rejected with LIMITS_MISSING and ADMIN OPEN of the global gate is REJECTED reason LIMITS_MISSING. Reply ORIGIN AdminAck{refTemplateId 77} and BROADCAST ConfigApplied{LIMITS, marketId 0}.
 */
@SuppressWarnings("all")
public final class CoreLimitsSetEncoder
{
    public static final int BLOCK_LENGTH = 44;
    public static final int TEMPLATE_ID = 77;
    public static final int SCHEMA_ID = 2;
    public static final int SCHEMA_VERSION = 15;
    public static final String SEMANTIC_VERSION = "0.15";
    public static final java.nio.ByteOrder BYTE_ORDER = java.nio.ByteOrder.LITTLE_ENDIAN;

    private final CoreLimitsSetEncoder parentMessage = this;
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

    public CoreLimitsSetEncoder wrap(final MutableDirectBuffer buffer, final int offset)
    {
        if (buffer != this.buffer)
        {
            this.buffer = buffer;
        }
        this.offset = offset;
        limit(offset + BLOCK_LENGTH);

        return this;
    }

    public CoreLimitsSetEncoder wrapAndApplyHeader(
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

    public CoreLimitsSetEncoder correlationId(final long value)
    {
        buffer.putLong(offset + 0, value, BYTE_ORDER);
        return this;
    }


    public static int configVersionId()
    {
        return 2;
    }

    public static int configVersionSinceVersion()
    {
        return 0;
    }

    public static int configVersionEncodingOffset()
    {
        return 8;
    }

    public static int configVersionEncodingLength()
    {
        return 4;
    }

    public static String configVersionMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long configVersionNullValue()
    {
        return 4294967295L;
    }

    public static long configVersionMinValue()
    {
        return 0L;
    }

    public static long configVersionMaxValue()
    {
        return 4294967294L;
    }

    public CoreLimitsSetEncoder configVersion(final long value)
    {
        buffer.putInt(offset + 8, (int)value, BYTE_ORDER);
        return this;
    }


    public static int orderRequestTtlMsId()
    {
        return 3;
    }

    public static int orderRequestTtlMsSinceVersion()
    {
        return 0;
    }

    public static int orderRequestTtlMsEncodingOffset()
    {
        return 12;
    }

    public static int orderRequestTtlMsEncodingLength()
    {
        return 8;
    }

    public static String orderRequestTtlMsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long orderRequestTtlMsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long orderRequestTtlMsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long orderRequestTtlMsMaxValue()
    {
        return 9223372036854775807L;
    }

    public CoreLimitsSetEncoder orderRequestTtlMs(final long value)
    {
        buffer.putLong(offset + 12, value, BYTE_ORDER);
        return this;
    }


    public static int moneyRequestTtlMsId()
    {
        return 4;
    }

    public static int moneyRequestTtlMsSinceVersion()
    {
        return 0;
    }

    public static int moneyRequestTtlMsEncodingOffset()
    {
        return 20;
    }

    public static int moneyRequestTtlMsEncodingLength()
    {
        return 8;
    }

    public static String moneyRequestTtlMsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static long moneyRequestTtlMsNullValue()
    {
        return -9223372036854775808L;
    }

    public static long moneyRequestTtlMsMinValue()
    {
        return -9223372036854775807L;
    }

    public static long moneyRequestTtlMsMaxValue()
    {
        return 9223372036854775807L;
    }

    public CoreLimitsSetEncoder moneyRequestTtlMs(final long value)
    {
        buffer.putLong(offset + 20, value, BYTE_ORDER);
        return this;
    }


    public static int orderEventRingCapacityId()
    {
        return 5;
    }

    public static int orderEventRingCapacitySinceVersion()
    {
        return 0;
    }

    public static int orderEventRingCapacityEncodingOffset()
    {
        return 28;
    }

    public static int orderEventRingCapacityEncodingLength()
    {
        return 4;
    }

    public static String orderEventRingCapacityMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int orderEventRingCapacityNullValue()
    {
        return -2147483648;
    }

    public static int orderEventRingCapacityMinValue()
    {
        return -2147483647;
    }

    public static int orderEventRingCapacityMaxValue()
    {
        return 2147483647;
    }

    public CoreLimitsSetEncoder orderEventRingCapacity(final int value)
    {
        buffer.putInt(offset + 28, value, BYTE_ORDER);
        return this;
    }


    public static int maxRememberedRequestsId()
    {
        return 6;
    }

    public static int maxRememberedRequestsSinceVersion()
    {
        return 0;
    }

    public static int maxRememberedRequestsEncodingOffset()
    {
        return 32;
    }

    public static int maxRememberedRequestsEncodingLength()
    {
        return 4;
    }

    public static String maxRememberedRequestsMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxRememberedRequestsNullValue()
    {
        return -2147483648;
    }

    public static int maxRememberedRequestsMinValue()
    {
        return -2147483647;
    }

    public static int maxRememberedRequestsMaxValue()
    {
        return 2147483647;
    }

    public CoreLimitsSetEncoder maxRememberedRequests(final int value)
    {
        buffer.putInt(offset + 32, value, BYTE_ORDER);
        return this;
    }


    public static int maxUsersId()
    {
        return 7;
    }

    public static int maxUsersSinceVersion()
    {
        return 0;
    }

    public static int maxUsersEncodingOffset()
    {
        return 36;
    }

    public static int maxUsersEncodingLength()
    {
        return 4;
    }

    public static String maxUsersMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxUsersNullValue()
    {
        return -2147483648;
    }

    public static int maxUsersMinValue()
    {
        return -2147483647;
    }

    public static int maxUsersMaxValue()
    {
        return 2147483647;
    }

    public CoreLimitsSetEncoder maxUsers(final int value)
    {
        buffer.putInt(offset + 36, value, BYTE_ORDER);
        return this;
    }


    public static int maxOpenOrdersId()
    {
        return 8;
    }

    public static int maxOpenOrdersSinceVersion()
    {
        return 0;
    }

    public static int maxOpenOrdersEncodingOffset()
    {
        return 40;
    }

    public static int maxOpenOrdersEncodingLength()
    {
        return 4;
    }

    public static String maxOpenOrdersMetaAttribute(final MetaAttribute metaAttribute)
    {
        if (MetaAttribute.PRESENCE == metaAttribute)
        {
            return "required";
        }

        return "";
    }

    public static int maxOpenOrdersNullValue()
    {
        return -2147483648;
    }

    public static int maxOpenOrdersMinValue()
    {
        return -2147483647;
    }

    public static int maxOpenOrdersMaxValue()
    {
        return 2147483647;
    }

    public CoreLimitsSetEncoder maxOpenOrders(final int value)
    {
        buffer.putInt(offset + 40, value, BYTE_ORDER);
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

        final CoreLimitsSetDecoder decoder = new CoreLimitsSetDecoder();
        decoder.wrap(buffer, offset, BLOCK_LENGTH, SCHEMA_VERSION);

        return decoder.appendTo(builder);
    }
}
