// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

/**
 * Cluster/transport constants for the core. Deliberately <b>disjoint</b> from the matching
 * engine so the two Aeron clusters can co-reside without colliding on shared-memory dirs or
 * driver dirs. The port base is not a constant: {@code CLUSTER_PORT_BASE} is a required setting
 * (the deployment profiles give core 9300 and the matching engine 9000).
 */
public final class InfrastructureConstants {

    private InfrastructureConstants() {
    }

    /** Ports consumed per node (matches the Aeron ClusterConfig layout). */
    public static final int PORTS_PER_NODE = 100;

    /** Shared-memory base dir for a node's cluster + archive state. */
    public static final String NODE_BASE_DIR_PREFIX = "/dev/shm/aeron-core/core";

    /** Term buffer length for UDP channels (matches the ME for parity). */
    public static final int TERM_BUFFER_LENGTH = 16 * 1024 * 1024;

    /** Session timeout. */
    public static final long SESSION_TIMEOUT_NS = 10_000_000_000L;

    // ==================== MONEY JOURNAL ====================
    // The money journal (dark until an ADMIN SetMoneyJournal on the log arms it, for example
    // `core-bridge.jar set-money-journal on`) is a dedicated publication
    // recorded by the node's OWN archive as a separate recording next to the consensus log: every
    // APPLIED money movement (money-journal-schema.xml, schema id=3), appended on the deterministic
    // service thread so all replicas produce byte-identical journal payloads. Substrate for the
    // external projector (Part 2). Mirrors the ME settlement journal (stream 4001 on the ME's own
    // driver); ids cannot collide across the two clusters (separate drivers) but stay disjoint
    // anyway for greppability.

    /** Aeron stream id the money journal is recorded/replayed on (node-local IPC). */
    public static final int MONEY_JOURNAL_STREAM_ID = 4101;

    /** Aeron IPC channel the money journal is published on. */
    public static final String MONEY_JOURNAL_CHANNEL = "aeron:ipc?term-length=4m";

    // ==================== ORDER JOURNAL ====================
    // One record per order event (order-journal-schema.xml, schema id 5), on from genesis on every member, recorded
    // by the member's own archive next to the consensus log. The channel's term length is the setting
    // CORE_ORDER_JOURNAL_TERM_LENGTH (OrderJournalSettings); the stream id is a format constant.

    /** Aeron stream id the order journal is recorded and replayed on (node-local IPC). */
    public static final int ORDER_JOURNAL_STREAM_ID = 4102;

    // ==================== BALANCE FEED SIDE-CHANNEL ====================
    // The conflated latest-value BalanceUpdate feed (dark unless BALANCE_FEED_CHANNEL names a
    // channel): a plain Aeron publication fed by its own agent thread, so live balance fanout
    // leaves the cluster egress path. Channel is deployment-shaped (multicast in colo, MDC in
    // cloud) and therefore env/stack-profile, not a constant — see BalanceFeedRuntime. Stream id
    // stays disjoint from the journal's 4101 for greppability, same policy as above.

    /** Default Aeron stream id the balance feed publishes on (BALANCE_FEED_STREAM_ID overrides). */
    public static final int BALANCE_FEED_STREAM_ID = 4201;
}
