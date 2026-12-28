// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/** The one reject vocabulary for every ORIGIN-replyable ingress command (money-schema v6, v7 additions 40..42; critic C3). Codes equal the wire values, so the publisher maps by {@link #code()}. */
public enum CoreRejectReason {
    NONE(0),
    RATE_LIMIT(1),
    CIRCUIT_BREAKER(2),
    SIZE_TOO_SMALL(3),
    SIZE_TOO_LARGE(4),
    NOTIONAL_TOO_SMALL(5),
    NOTIONAL_TOO_LARGE(6),
    PRICE_COLLAR(7),
    OPEN_ORDER_LIMIT(8),
    INSUFFICIENT_FUNDS(9),
    POSITION_LIMIT(10),
    DUPLICATE_CLIENT_ORDER_ID(11),
    REQUEST_ID_PAYLOAD_MISMATCH(12),
    UNKNOWN_ORDER(13),
    NOT_OWNER(14),
    INVALID(15),
    EXPIRED(16),
    NOT_OPEN(17),
    GATE_CLOSED(18),
    UNKNOWN_MARKET(19),
    UNAUTHORIZED_CLASS(20),
    MISSING_REQUEST_ID(21),
    ME_REJECTED(23),
    ME_UNKNOWN_LEG(24),
    ME_CAPACITY(25),
    ME_CONFLICT(26),
    HOLD_FAULT(27),
    UNSUPPORTED_FLAGS(29),
    NO_REFERENCE_PRICE(30),
    AMEND_PENDING(31),
    /** The engine remembers as many requests as the limits record allows; nothing was recorded, send it again later. */
    TOO_MANY_PENDING_REQUESTS(32),
    STOP_WOULD_TRIGGER_IMMEDIATELY(33),
    UNSUPPORTED_TIF(34),
    UNREGISTERED_SESSION(35),
    NOT_RESUMABLE(36),
    /** Behaviour v2: price outside the recorded market band. */
    PRICE_OUT_OF_BAND(37),
    /** Behaviour v2: price not a multiple of the recorded tick size. */
    PRICE_OFF_TICK(38),
    /** Behaviour v2: quantity not a multiple of the recorded lot size. */
    QTY_OFF_LOT(39),
    /** v7: ADMIN OPEN refused while the feed is latched. */
    FEED_HALTED(40),
    /** v7: ADMIN OPEN refused while meBehaviorVersion &lt; 2 under core behaviour v3. */
    ME_LANE_INACTIVE(41),
    /** v7: terminal REJECTED after an INVALID 8 outcome on a pending command, or the REPLACED abort of an AMEND. */
    ME_INVALID(42),
    /** v7: terminal REJECTED or the REPLACED abort after RELEASED 7 on a pending command. */
    ME_RELEASED(43),
    /** AdminAck only: a BRIDGE RegisterSession whose identity a different registered, live session holds. */
    DUPLICATE_IDENTITY(44),
    /**
     * AdminAck only: an OPEN of GLOBAL while a halt holder awaits the operator's acknowledgement
     * (HOLDER_NONGAP_AWAITING_OPEN) that does not name BRIDGE_HALT.
     */
    HALT_HOLDER_PENDING(45),
    /** v14: the start check after a leader change runs; nothing was recorded, the client may send again. */
    START_CHECK(46),
    /** v14: the core is behind its match engine or its money database. */
    CORE_BEHIND(47),
    /** v14: the match engine is older than the core. */
    MATCH_BEHIND(48),
    /** v15, AdminAck only: an OPEN of a market whose book the match engine has not reported yet. */
    BOOK_NOT_READY(49),
    /** v14: no forwarder or no bridge is registered; nothing was recorded, the client may send again. */
    NO_MATCHING(50),
    /** v15, AdminAck only: an OPEN of GLOBAL before a CoreLimitsSet named its three bounds. */
    LIMITS_MISSING(51),
    /** v15: the exchange is held; nothing was recorded, the client may send it again after the hold. */
    EXCHANGE_HELD(52),
    /** v15: the exchange is sealed, for good: nothing was recorded and nothing ever will be. */
    EXCHANGE_SEALED(53),
    /** v15, AdminAck only: the restore id is not the one of the hold, or the one of a hold that was lifted. */
    HOLD_MISMATCH(54),
    /** v15, AdminAck only: a seal that does not accept exactly what is missing. */
    SEAL_NOT_READY(55),
    /** v15, AdminAck only: a seal for another money journal sequence than the core's. */
    MONEY_MOVED(56),
    /**
     * v15: a create while the engine holds as many open orders of all users as the limits record allows; nothing was recorded.
     * {@link #OPEN_ORDER_LIMIT} is the limit of one user.
     */
    TOO_MANY_OPEN_ORDERS(57),
    /** v15, AdminAck only: a CoreLimitsSet with fewer users or open orders than there are. */
    LIMIT_BELOW_USE(58),
    /** v15, AdminAck only: more open orders than the table of the matching engine is for ({@code MatchTable}). */
    LIMIT_ABOVE_MATCH(59),
    /** v15: a create or an amend of an account whose new orders are blocked; nothing was recorded. */
    ACCOUNT_LOCKED(60),
    /** v15, AdminAck only: a SetAccountLock for a user without an account. */
    UNKNOWN_USER(61),
    /** v15, only on a CANCELLED event: an ADMIN cancelled the order, not its owner. */
    CANCELLED_BY_ADMIN(62),
    /** v15: an AdminCancelOrder while the exchange is not open for cancels only; nothing was recorded. */
    NOT_CANCELS_ONLY(63);

    private final int code;

    CoreRejectReason(final int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }
}
