// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.core.application.engine.config.BehaviourTable;

/**
 * The core's member version (the kit's {@link MemberCompat}) and the capabilities it stands for. The level rises by
 * exactly one in every release that changes {@link #manifest()}; {@code MemberCompatManifestTest} refuses a changed
 * manifest at an unchanged level. Core and match levels are independent numbers.
 *
 * <p>Every consensus module and service container context carries {@link #own()}'s app version and the kit validator
 * ({@link ClusterConfig#memberCompat}), the replica binding returns the same pair, and {@code /ready} reports it
 * ({@code compat=}): the value the validator uses, never what a launcher asked for.</p>
 */
public final class CoreMemberCompat {

    /**
     * g10.0 speaks money schema 15 and money journal 3 only: a market can be added to the running core. It keeps the
     * highest match journal head reported in a start check until the feed has read up to it, and lets only a pass that
     * names it end the match part; a ninth check takes the place of the eighth. It refuses a deposit until the
     * money part of a start check has passed, and for good when the money database is ahead. A start check
     * that waited for its answers closes only with an operator's pass (StartCheckPart OPERATOR). The START_CHECK section of
     * the snapshot grew by what it keeps. An account can be locked against withdrawals and new orders (section
     * ACCOUNT_LOCKS, one account-lock record for each account that was ever locked), and an ADMIN can cancel a user's
     * order while the exchange only cancels (order flag bit 10, request kind 7). A quarantined order whose leg the match
     * engine does not have ends when a quarantine exit asked for its cancel (order flag bit 11) and the account is locked
     * against withdrawals and new orders; a Withdraw from an ADMIN session passes the withdrawal lock. A g9 member would
     * drop every frame of that version, and would open the exchange where a g10
     * member keeps it closed, so g10 requires a clean genesis and cannot share a cluster, log or snapshot with g9, also
     * where both name behaviour 5.
     * g9.0 records behaviour 5 at the genesis, the only one it runs, and speaks money schema 14 and snapshot layout 12
     * only. Every frame and journal record is written in the version of the recorded behaviour. The log now says which
     * build leads each term, as replicated state, and a behaviour switch or a wire ceiling is judged by it; a pending
     * command keeps the behaviour it was minted under; a tripped breaker says who tripped it; a timer id in no known band
     * stops the member. A g8 member would apply the same log differently, so g9 requires a clean genesis and cannot
     * share a cluster, log or snapshot with g8.
     * g8.0 binds every trade to core's own orders before any money moves: a trade whose sides do not name live orders of
     * their parties, on that market and side, on a leg core accepts, within the leg's quantity, the order's limit and the
     * order's hold, is refused and latches the feed, where a g7 member settled it first. A settle debit no longer draws
     * on the payer's available balance. It also refuses a deposit to a user id that is not positive and a balance
     * snapshot, a hold snapshot or a pending dispatch replay asked for by a user-scoped key, and it counts only order
     * requests against the per-user request cap. A CancelOrder from an ADMIN session cancels a quarantined order at the
     * ME, where a g7 member refuses the frame. Every MARKET create carries the worst price it may trade at, stored on the
     * order; a price-less sell has a notional for the size limits; a market order needs a quote on the side it takes.
     * While a market's breaker is tripped or a gate over it is closed, its stops and iceberg refills wait, and after the
     * reopening its stops wait for the first trade. A g7 member and a g8 member would apply the same log
     * differently, so g8 requires a clean genesis and cannot share a cluster, log or snapshot with g7.
     * g7.0 enforces the schema-declared 64-entry MeJournalTradeBatch cap at the replicated ingress fence. A g6 member
     * would apply entries above the cap while a g7 member refuses the same logged frame, so g7 requires a clean
     * genesis and cannot share a cluster, log or snapshot with g6.
     * g6.0 requires a clean genesis for all behaviours. CREATE and AMEND now reserve fillable quantities by
     * side. The distinct g5.0 routed protocol uses money schema 13 and cannot share this v12 generation.
     * g4.0 starts from a clean genesis. A v12 behaviour-5 proposal refused by g3 can now install a recorded
     * catalog. Reading an old log from the beginning could therefore change which deposits applied. Layout 9
     * still serves behaviour 4 inside this generation, and layout 10 serves behaviour 5.
     * g3.0: the ingress gate takes exactly one layout per version (root block, group entries and frame end exact; a
     * longer block or a trailing byte is refused). The gate runs where every member applies the log, so a g2 build,
     * which accepts a longer block and applies the command, and a g3 build, which refuses it, would apply the same log
     * differently: they can never share a cluster, and g3 starts from a clean genesis (a g3 member refuses a g2 peer,
     * log term or snapshot). Money schema 12 (the wire floor and top), order journal 2 and snapshot layout v9 as g2.0.
     * g2.0 was money schema 12 at a clean genesis; g1.1 the first build after the member-compat genesis.
     */
    public static final MemberCompat MEMBER_COMPAT = MemberCompat.of(BehaviourTable.MEMBER_GENERATION, BehaviourTable.MEMBER_LEVEL);

    private CoreMemberCompat() {
    }

    /** The version this build runs: {@link #MEMBER_COMPAT} outside the process tests (the kit's test seam). */
    public static MemberCompat own() {
        return MemberCompat.effective(MEMBER_COMPAT);
    }

    /** The lowest money-schema version this jar accepts. */
    public static int wireFloor() {
        return CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION;
    }

    /** The highest money-schema version this jar accepts. */
    public static int wireTop() {
        return BehaviourTable.CURRENT.maxWire();
    }

    public static int[] behaviors() {
        return BehaviourTable.CURRENT.behaviours();
    }

    /** The balance snapshot layouts this build reads (current, and previous when it carries one). */
    public static int[] layouts() {
        final var l = BalanceSnapshotCodec.LAYOUTS;
        return l.previous() == null ? new int[] {l.current().version()}
                : new int[] {l.previous().version(), l.current().version()};
    }

    /** The capability manifest of this build (the committed {@code compat/manifest-g<g>.<level>.txt}). */
    public static MemberCompat.Manifest manifest() {
        return MemberCompat.Manifest.builder()
                .wire(wireFloor(), wireTop())
                .behaviors(behaviors())
                .layouts(BalanceSnapshotCodec.LAYOUTS)
                .journal("money-schema", com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.SCHEMA_ID,
                        com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.SCHEMA_VERSION)
                .journal("money-journal",
                        com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder.SCHEMA_ID,
                        com.openexchange.core.infrastructure.journal.generated.MessageHeaderDecoder.SCHEMA_VERSION)
                .journal("order-journal",
                        com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderDecoder.SCHEMA_ID,
                        com.openexchange.core.infrastructure.orderjournal.generated.MessageHeaderDecoder.SCHEMA_VERSION)
                .build();
    }

    /**
     * The bytes of each snapshot record the log's state is kept in (the committed {@code compat/records-g<g>.<level>.txt}).
     * A record that grows changes what a member of this generation reads and writes, even at an unchanged layout version.
     */
    static String recordSizes() {
        return "format=snapshot-record-sizes/1\n"
                + "record=account-lock bytes=" + BalanceSnapshotCodec.ACCOUNT_LOCK_BYTES + "\n"
                + "record=exchange-hold bytes=" + com.openexchange.core.application.engine.hold.ExchangeHold.IMAGE_BYTES + "\n"
                + "record=feed-state bytes=" + com.openexchange.core.application.engine.feed.FeedState.SNAPSHOT_BYTES + "\n"
                + "record=hold bytes=" + BalanceSnapshotCodec.HOLD_BYTES + "\n"
                + "record=limits bytes=" + BalanceSnapshotCodec.LIMITS_BYTES + "\n"
                + "record=market bytes=" + com.openexchange.core.application.engine.order.MarketRisk.SNAPSHOT_BYTES + "\n"
                + "record=order bytes=" + com.openexchange.core.application.engine.order.CoreOrder.SNAPSHOT_BYTES + "\n"
                + "record=start-check-head bytes=" + com.openexchange.core.application.engine.startcheck.StartCheck.HEAD_BYTES + "\n"
                + "record=start-check-open bytes=" + com.openexchange.core.application.engine.startcheck.StartCheck.CHECK_BYTES + "\n"
                + "record=start-check-range bytes=" + com.openexchange.core.application.engine.startcheck.StartCheck.RANGE_BYTES + "\n"
                + "record=user-risk-head bytes="
                + com.openexchange.core.application.engine.order.UserRisk.snapshotBytes(0) + "\n";
    }

    /** The {@code /health} and {@code /ready} tokens for {@code own} on this driver mode. */
    static MemberCompat.Capabilities capabilities(final MemberCompat own, final boolean externalDriver) {
        return new MemberCompat.Capabilities(own, wireFloor(), wireTop(), behaviors(), layouts(),
                externalDriver ? "external" : "embedded");
    }
}
