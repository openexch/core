// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.config;

/**
 * The replicated core limits record: how long the decision on an order request and on a money request is remembered under
 * its requestId, how many of these decisions the engine remembers at most, how many users and open orders it holds at most,
 * and how many order events the replay ring keeps.
 * These decide admission and snapshot bytes, so they are a logged ADMIN record (CoreLimitsSet), never a member's
 * environment: every replica changes them at the same log position and a replay of that log changes them there too. The
 * record is snapshotted. A core that has never seen a CoreLimitsSet runs on the genesis record, version 0. That record has no
 * bound on remembered requests, users or open orders: they depend on the heap of the members, so there is no value that is
 * right without asking. Before a CoreLimitsSet names them every deposit is refused and the global gate does not open. {@link CoreCapacity} says
 * whether a heap is large enough for them.
 */
public final class CoreLimits {

    /** A create, cancel, amend or quarantine exit: long enough for a client to send it again after a lost answer. */
    public static final long DEFAULT_ORDER_REQUEST_TTL_MS = 60_000L;
    /** A deposit or withdrawal: long enough for a payment system to come back after an outage of its own. */
    public static final long DEFAULT_MONEY_REQUEST_TTL_MS = 15 * 60_000L;
    public static final int DEFAULT_ORDER_EVENT_RING_CAPACITY = 65_536;

    public static final long MIN_ORDER_REQUEST_TTL_MS = 10_000L;
    public static final long MAX_ORDER_REQUEST_TTL_MS = 15 * 60_000L;
    public static final long MIN_MONEY_REQUEST_TTL_MS = 60_000L;
    public static final long MAX_MONEY_REQUEST_TTL_MS = 24 * 3_600_000L;

    /**
     * The bound on remembered requests, order and money together, for the whole engine. At the bound a new create, and an
     * amend that does not only reduce, is refused. Cancels, reducing amends, quarantine exits, deposits and withdrawals go on
     * into a reserve of one part in {@link #RESERVE_PART} on top. One remembered request takes 95 to 125 bytes of heap (its
     * row, two index places and its deadline) and 58 bytes of the snapshot image. The image is one array below 2^31 bytes:
     * the largest bound with its reserve is 20 million rows, 1.16 GB, and leaves 0.98 GB for everything else in it.
     */
    public static final int MIN_REMEMBERED_REQUESTS = 1_000;
    public static final int MAX_REMEMBERED_REQUESTS = 16_000_000;
    public static final int RESERVE_PART = 4;

    /**
     * The bound on users: every user id with an account, and an account is never removed. Only the first deposit of a new user
     * is refused at it. The bound on open orders: every order from its create until it has ended and the matching engine
     * has confirmed that it forgot it. Only a create is refused at it. The largest values stay below what one snapshot image can hold with a small catalog; what a member can
     * hold is {@link CoreCapacity}.
     */
    public static final int MAX_USERS = 10_000_000;
    public static final int MAX_OPEN_ORDERS = 5_000_000;

    /**
     * The largest ring whose retained events fit in one snapshot section's length field: that field is a 32-bit count
     * of bytes and a retained event is 192 bytes (the money-schema v11 OrderEvent) behind a 16-byte head. A literal: it
     * is a replicated decision, so it moves only with a declared genesis bump. It bounds that one field only, not the
     * image: the whole image is addressed with 32-bit offsets, so a ring near this bound next to the other sections
     * would still not serialize, and shrinking a ring that large copies the kept events into a temporary on the service
     * thread. A capacity above it is refused when it is set; capacities that are actually used sit far below it.
     */
    public static final int MAX_ORDER_EVENT_RING_CAPACITY = (Integer.MAX_VALUE - 16) / 192;

    /** The outcome of one CoreLimitsSet against the recorded state. */
    public enum Decision { INVALID, DUPLICATE, STALE, ACCEPT }

    private long version;
    private long orderRequestTtlMs = DEFAULT_ORDER_REQUEST_TTL_MS;
    private long moneyRequestTtlMs = DEFAULT_MONEY_REQUEST_TTL_MS;
    private int orderEventRingCapacity = DEFAULT_ORDER_EVENT_RING_CAPACITY;
    /** 0 = no record has named one; the same for the two below. */
    private int maxRememberedRequests;
    private int maxUsers;
    private int maxOpenOrders;

    public long version() {
        return version;
    }

    public long orderRequestTtlMs() {
        return orderRequestTtlMs;
    }

    public long moneyRequestTtlMs() {
        return moneyRequestTtlMs;
    }

    public int orderEventRingCapacity() {
        return orderEventRingCapacity;
    }

    /** The bound of the record; 0 while none has named one. */
    public int maxRememberedRequests() {
        return maxRememberedRequests;
    }

    /** The bound of the record on users; 0 while none has named one. */
    public int maxUsers() {
        return maxUsers;
    }

    /** The bound of the record on the open orders of all users; 0 while none has named one. */
    public int maxOpenOrders() {
        return maxOpenOrders;
    }

    /**
     * How many requests may be remembered before a new one is refused.
     *
     * @param reserve whether the request may use the reserve: it ends or reduces an order, or it is a money request
     */
    public int roomForRequests(final boolean reserve) {
        return reserve ? maxRememberedRequests + maxRememberedRequests / RESERVE_PART : maxRememberedRequests;
    }

    /** Structural validity of a record. */
    public static boolean valid(final long orderRequestTtlMs, final long moneyRequestTtlMs, final int orderEventRingCapacity,
                                final int maxRememberedRequests, final int maxUsers, final int maxOpenOrders) {
        return orderRequestTtlMs >= MIN_ORDER_REQUEST_TTL_MS && orderRequestTtlMs <= MAX_ORDER_REQUEST_TTL_MS
                && moneyRequestTtlMs >= MIN_MONEY_REQUEST_TTL_MS && moneyRequestTtlMs <= MAX_MONEY_REQUEST_TTL_MS
                && orderEventRingCapacity >= 0 && orderEventRingCapacity <= MAX_ORDER_EVENT_RING_CAPACITY
                && maxRememberedRequests >= MIN_REMEMBERED_REQUESTS && maxRememberedRequests <= MAX_REMEMBERED_REQUESTS
                && maxUsers >= 1 && maxUsers <= MAX_USERS && maxOpenOrders >= 1 && maxOpenOrders <= MAX_OPEN_ORDERS;
    }

    /** The restore check: a valid record, or the genesis record, which misses all three bounds. */
    public static boolean restorable(final long version, final long orderRequestTtlMs, final long moneyRequestTtlMs,
                                     final int orderEventRingCapacity, final int maxRememberedRequests, final int maxUsers,
                                     final int maxOpenOrders) {
        final boolean unbounded = version == 0 && maxRememberedRequests == 0 && maxUsers == 0 && maxOpenOrders == 0;
        return version >= 0 && valid(orderRequestTtlMs, moneyRequestTtlMs, orderEventRingCapacity,
                unbounded ? MIN_REMEMBERED_REQUESTS : maxRememberedRequests, unbounded ? 1 : maxUsers,
                unbounded ? 1 : maxOpenOrders);
    }

    /** The decision for a command, reading only the command and the recorded state. Mutates nothing. */
    public Decision decide(final long configVersion, final long orderTtlMs, final long moneyTtlMs, final int ringCapacity,
                           final int maxRemembered, final int users, final int openOrders) {
        if (!valid(orderTtlMs, moneyTtlMs, ringCapacity, maxRemembered, users, openOrders)) {
            return Decision.INVALID;
        }
        if (configVersion == version && configVersion != 0 && orderTtlMs == orderRequestTtlMs
                && moneyTtlMs == moneyRequestTtlMs && ringCapacity == orderEventRingCapacity
                && maxRemembered == maxRememberedRequests && users == maxUsers && openOrders == maxOpenOrders) {
            return Decision.DUPLICATE;
        }
        if (configVersion <= version) {
            return Decision.STALE;
        }
        return Decision.ACCEPT;
    }

    /** Whether a record differs from this one in nothing but higher bounds: all that may change before the opening. */
    public boolean onlyRaises(final long orderTtlMs, final long moneyTtlMs, final int ringCapacity, final int maxRemembered,
                              final int users, final int openOrders) {
        return orderTtlMs == orderRequestTtlMs && moneyTtlMs == moneyRequestTtlMs && ringCapacity == orderEventRingCapacity
                && maxRemembered >= maxRememberedRequests && users >= maxUsers && openOrders >= maxOpenOrders;
    }

    /** Record an accepted command (or a restored record). */
    public void set(final long configVersion, final long orderTtlMs, final long moneyTtlMs, final int ringCapacity,
                    final int maxRemembered, final int users, final int openOrders) {
        version = configVersion;
        orderRequestTtlMs = orderTtlMs;
        moneyRequestTtlMs = moneyTtlMs;
        orderEventRingCapacity = ringCapacity;
        maxRememberedRequests = maxRemembered;
        maxUsers = users;
        maxOpenOrders = openOrders;
    }
}
