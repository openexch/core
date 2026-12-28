/* Generated SBE (Simple Binary Encoding) message codec. */
package com.openexchange.core.infrastructure.generated;

@SuppressWarnings("all")
public enum CoreRejectReason
{
    NONE((short)0),

    RATE_LIMIT((short)1),

    CIRCUIT_BREAKER((short)2),

    SIZE_TOO_SMALL((short)3),

    SIZE_TOO_LARGE((short)4),

    NOTIONAL_TOO_SMALL((short)5),

    NOTIONAL_TOO_LARGE((short)6),

    PRICE_COLLAR((short)7),

    OPEN_ORDER_LIMIT((short)8),

    INSUFFICIENT_FUNDS((short)9),

    POSITION_LIMIT((short)10),

    DUPLICATE_CLIENT_ORDER_ID((short)11),

    REQUEST_ID_PAYLOAD_MISMATCH((short)12),

    UNKNOWN_ORDER((short)13),

    NOT_OWNER((short)14),

    INVALID((short)15),

    EXPIRED((short)16),

    NOT_OPEN((short)17),


    /**
     * the order-entry gate is SUSPENDED; also the refusal (detail 0) of every money and order command that arrives before the genesis CoreConfig is recorded
     */
    GATE_CLOSED((short)18),

    UNKNOWN_MARKET((short)19),

    UNAUTHORIZED_CLASS((short)20),

    MISSING_REQUEST_ID((short)21),

    ME_REJECTED((short)23),

    ME_UNKNOWN_LEG((short)24),

    ME_CAPACITY((short)25),

    ME_CONFLICT((short)26),

    HOLD_FAULT((short)27),

    UNSUPPORTED_FLAGS((short)29),

    NO_REFERENCE_PRICE((short)30),

    AMEND_PENDING((short)31),


    /**
     * v15: the engine remembers as many requests as the limits record allows (before v15: a cap per user). Nothing changed and nothing was recorded; the same requestId works once there is room
     */
    TOO_MANY_PENDING_REQUESTS((short)32),

    STOP_WOULD_TRIGGER_IMMEDIATELY((short)33),

    UNSUPPORTED_TIF((short)34),

    UNREGISTERED_SESSION((short)35),

    NOT_RESUMABLE((short)36),


    /**
     * behaviour v2: price outside the recorded market [minPrice, maxPrice] (RC1 S7)
     */
    PRICE_OUT_OF_BAND((short)37),


    /**
     * behaviour v2: price not a multiple of the recorded tickSize (RC1 S7)
     */
    PRICE_OFF_TICK((short)38),


    /**
     * behaviour v2: quantity not a multiple of the recorded lotSize (RC1 S7)
     */
    QTY_OFF_LOT((short)39),


    /**
     * v7: ADMIN OPEN refused while the feed is latched (RC2 S7)
     */
    FEED_HALTED((short)40),


    /**
     * v7: ADMIN OPEN refused while meBehaviorVersion &lt; 2 under core behaviour v3 (RC2 S7/S8)
     */
    ME_LANE_INACTIVE((short)41),


    /**
     * v7: terminal REJECTED after an INVALID 8 outcome on a pending command, or the REPLACED abort of an AMEND (RC2 S8)
     */
    ME_INVALID((short)42),


    /**
     * v7 (RC2 S8, appended D-S8-1): terminal REJECTED or the REPLACED abort after RELEASED 7 on a pending command
     */
    ME_RELEASED((short)43),


    /**
     * named in v14, sent before: AdminAck only. A BRIDGE RegisterSession whose identity a different live session holds
     */
    DUPLICATE_IDENTITY((short)44),


    /**
     * named in v14, sent before: AdminAck only. An OPEN of GLOBAL that does not name BRIDGE_HALT while a halt holder awaits the operator
     */
    HALT_HOLDER_PENDING((short)45),


    /**
     * v14: the start check after a leader change runs. On a create or an amend: nothing was recorded, send it again. On AdminAck: ADMIN OPEN does not end the check, and StartCheckPass does not pass MATCH before the core has read the entries the match engine reported, unless it names the last of them, nor OPERATOR before the other parts
     */
    START_CHECK((short)46),


    /**
     * v14: the core is behind its match engine or its money database (gate reason CORE_BEHIND). Create, amend, ADMIN OPEN and FeedLatchClear are refused; a FeedHalt is not
     */
    CORE_BEHIND((short)47),


    /**
     * v14: the match engine is older than the core (gate reason MATCH_BEHIND); also StartCheckPass for a part whose latest answer is older
     */
    MATCH_BEHIND((short)48),


    /**
     * v15: AdminAck only. ADMIN OPEN of a market while its gate holds BOOK_PENDING; nothing changed
     */
    BOOK_NOT_READY((short)49),


    /**
     * v14: no forwarder or no bridge has been registered for 5 seconds, and nothing else closes the gate (gate reason NO_MATCHING). On a create or an amend: nothing was recorded, send it again. On AdminAck: ADMIN OPEN does not clear it, it ends by itself
     */
    NO_MATCHING((short)50),


    /**
     * v15: the exchange is held (gate reason EXCHANGE_HELD). On an order command: nothing was recorded, send it again after the hold. On AdminAck: only the lift of the hold ends it
     */
    EXCHANGE_HELD((short)52),


    /**
     * v15: the exchange is sealed (gate reason EXCHANGE_SEALED). FINAL: nothing was recorded and no command changes this exchange again
     */
    EXCHANGE_SEALED((short)53),


    /**
     * v15: AdminAck to ExchangeHold and ExchangeSeal only: the restoreId is not the one of the hold, or it is the one of a hold that was lifted
     */
    HOLD_MISMATCH((short)54),


    /**
     * v15: AdminAck to ExchangeSeal only: acceptedMissing is not what is missing; AdminAck.configVersion carries the ExchangeMissing bits
     */
    SEAL_NOT_READY((short)55),


    /**
     * v15: AdminAck to ExchangeSeal only: expectedMoneySeq is not the money journal sequence of the core
     */
    MONEY_MOVED((short)56),


    /**
     * v15: AdminAck only. ADMIN OPEN of the global gate before a CoreLimitsSet named maxRememberedRequests, maxUsers and maxOpenOrders; nothing changed
     */
    LIMITS_MISSING((short)51),


    /**
     * v15: a create while the engine holds as many open orders of all users as the limits record allows (maxOpenOrders); an order that has ended counts until the matching engine has confirmed its release. Nothing changed and nothing was recorded; the same requestId works once there is room. OPEN_ORDER_LIMIT is the limit of one user
     */
    TOO_MANY_OPEN_ORDERS((short)57),


    /**
     * v15: AdminAck only. A CoreLimitsSet whose maxUsers or maxOpenOrders is below the number of users or open orders (ended ones with an unconfirmed release included) there are; nothing changed
     */
    LIMIT_BELOW_USE((short)58),


    /**
     * v15: AdminAck only. maxOpenOrders is not below 80 percent of commandLedgerCapacity, the table of the matching engine (5 x maxOpenOrders &lt; 4 x commandLedgerCapacity is needed). To a CoreLimitsSet: nothing changed. To an ADMIN OPEN of the global gate: the limits were recorded before the matching engine was known; no record lowers a bound before the opening, so start again with a new genesis
     */
    LIMIT_ABOVE_MATCH((short)59),


    /**
     * v15: a create or an amend of an account whose new orders are blocked (SetAccountLock 79). Nothing was recorded; the same requestId works once the lock is gone. Cancels are always taken
     */
    ACCOUNT_LOCKED((short)60),


    /**
     * v15: AdminAck only. A SetAccountLock for a user without an account; nothing changed
     */
    UNKNOWN_USER((short)61),


    /**
     * v15: only on an OrderEvent CANCELLED (and its order journal record): an ADMIN cancelled the order with AdminCancelOrder 90, not its owner
     */
    CANCELLED_BY_ADMIN((short)62),


    /**
     * v15: an AdminCancelOrder while the global gate does not have the reason CANCELS_ONLY; nothing changed and nothing was recorded
     */
    NOT_CANCELS_ONLY((short)63),

    /**
     * To be used to represent not present or null.
     */
    NULL_VAL((short)255);

    private final short value;

    CoreRejectReason(final short value)
    {
        this.value = value;
    }

    /**
     * The raw encoded value in the Java type representation.
     *
     * @return the raw value encoded.
     */
    public short value()
    {
        return value;
    }

    /**
     * Lookup the enum value representing the value.
     *
     * @param value encoded to be looked up.
     * @return the enum value representing the value.
     */
    public static CoreRejectReason get(final short value)
    {
        switch (value)
        {
            case 0: return NONE;
            case 1: return RATE_LIMIT;
            case 2: return CIRCUIT_BREAKER;
            case 3: return SIZE_TOO_SMALL;
            case 4: return SIZE_TOO_LARGE;
            case 5: return NOTIONAL_TOO_SMALL;
            case 6: return NOTIONAL_TOO_LARGE;
            case 7: return PRICE_COLLAR;
            case 8: return OPEN_ORDER_LIMIT;
            case 9: return INSUFFICIENT_FUNDS;
            case 10: return POSITION_LIMIT;
            case 11: return DUPLICATE_CLIENT_ORDER_ID;
            case 12: return REQUEST_ID_PAYLOAD_MISMATCH;
            case 13: return UNKNOWN_ORDER;
            case 14: return NOT_OWNER;
            case 15: return INVALID;
            case 16: return EXPIRED;
            case 17: return NOT_OPEN;
            case 18: return GATE_CLOSED;
            case 19: return UNKNOWN_MARKET;
            case 20: return UNAUTHORIZED_CLASS;
            case 21: return MISSING_REQUEST_ID;
            case 23: return ME_REJECTED;
            case 24: return ME_UNKNOWN_LEG;
            case 25: return ME_CAPACITY;
            case 26: return ME_CONFLICT;
            case 27: return HOLD_FAULT;
            case 29: return UNSUPPORTED_FLAGS;
            case 30: return NO_REFERENCE_PRICE;
            case 31: return AMEND_PENDING;
            case 32: return TOO_MANY_PENDING_REQUESTS;
            case 33: return STOP_WOULD_TRIGGER_IMMEDIATELY;
            case 34: return UNSUPPORTED_TIF;
            case 35: return UNREGISTERED_SESSION;
            case 36: return NOT_RESUMABLE;
            case 37: return PRICE_OUT_OF_BAND;
            case 38: return PRICE_OFF_TICK;
            case 39: return QTY_OFF_LOT;
            case 40: return FEED_HALTED;
            case 41: return ME_LANE_INACTIVE;
            case 42: return ME_INVALID;
            case 43: return ME_RELEASED;
            case 44: return DUPLICATE_IDENTITY;
            case 45: return HALT_HOLDER_PENDING;
            case 46: return START_CHECK;
            case 47: return CORE_BEHIND;
            case 48: return MATCH_BEHIND;
            case 49: return BOOK_NOT_READY;
            case 50: return NO_MATCHING;
            case 52: return EXCHANGE_HELD;
            case 53: return EXCHANGE_SEALED;
            case 54: return HOLD_MISMATCH;
            case 55: return SEAL_NOT_READY;
            case 56: return MONEY_MOVED;
            case 51: return LIMITS_MISSING;
            case 57: return TOO_MANY_OPEN_ORDERS;
            case 58: return LIMIT_BELOW_USE;
            case 59: return LIMIT_ABOVE_MATCH;
            case 60: return ACCOUNT_LOCKED;
            case 61: return UNKNOWN_USER;
            case 62: return CANCELLED_BY_ADMIN;
            case 63: return NOT_CANCELS_ONLY;
            case 255: return NULL_VAL;
        }

        throw new IllegalArgumentException("Unknown value: " + value);
    }
}
