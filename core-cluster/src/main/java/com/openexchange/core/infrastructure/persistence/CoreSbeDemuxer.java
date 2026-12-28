// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.session.SessionAuthority;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.infrastructure.generated.EgressChannelsDecoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateDecoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.ReferencePriceConfigSetCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.generated.AmendOrderDecoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CancelOrderDecoder;
import com.openexchange.core.infrastructure.generated.CircuitBreakerDecoder;
import com.openexchange.core.infrastructure.generated.CoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.CreateOrderDecoder;
import com.openexchange.core.infrastructure.generated.DepositDecoder;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.ExchangeHoldDecoder;
import com.openexchange.core.infrastructure.generated.ExchangeSealDecoder;
import com.openexchange.core.infrastructure.generated.FeedHaltDecoder;
import com.openexchange.core.infrastructure.generated.FeedLatchClearDecoder;
import com.openexchange.core.infrastructure.generated.MarketTickDecoder;
import com.openexchange.core.infrastructure.generated.MeCommandOutcomeDecoder;
import com.openexchange.core.infrastructure.generated.MeCommandReleaseDecoder;
import com.openexchange.core.infrastructure.generated.MeEngineConfigDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTerminalDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderEntryGateDecoder;
import com.openexchange.core.infrastructure.generated.QuarantineOrderDecoder;
import com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder;
import com.openexchange.core.infrastructure.generated.RegisterSessionDecoder;
import com.openexchange.core.infrastructure.generated.RequestExchangeHoldDecoder;
import com.openexchange.core.infrastructure.generated.RequestHaltStateDecoder;
import com.openexchange.core.infrastructure.generated.RequestLedgerPageDecoder;
import com.openexchange.core.infrastructure.generated.RequestOrderSnapshotDecoder;
import com.openexchange.core.infrastructure.generated.RequestPendingDispatchDecoder;
import com.openexchange.core.infrastructure.generated.RiskConfigSetDecoder;
import com.openexchange.core.infrastructure.generated.SetAccountLockDecoder;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceConfigSetDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePricesDecoder;
import com.openexchange.core.infrastructure.generated.StartCheckPart;
import com.openexchange.core.infrastructure.generated.StartCheckPassDecoder;
import com.openexchange.core.infrastructure.generated.StartCheckReportDecoder;
import com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder;
import com.openexchange.core.infrastructure.generated.ReferencePriceState;
import com.openexchange.core.infrastructure.generated.RequestCoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.RequestOrderEventsDecoder;
import com.openexchange.core.infrastructure.generated.AddMarketDecoder;
import com.openexchange.core.infrastructure.generated.AdminCancelOrderDecoder;
import com.openexchange.core.infrastructure.generated.MeMarketAddedDecoder;
import com.openexchange.core.infrastructure.generated.RequestUserBalancesDecoder;
import com.openexchange.core.infrastructure.generated.WithdrawDecoder;
import com.openexchange.cluster.WireCeiling;
import com.openexchange.core.infrastructure.MoneySchemaLayout;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteOrder;

/**
 * Inbound adapter: decodes an SBE ingress message into a pooled domain command and drives the
 * {@link CoreEngine}. Zero allocation, zero string parsing on the hot path; decoders and command
 * objects are reused. The domain never sees a byte buffer; it only ever receives commands.
 *
 * <p><b>The ingress fence (port of the ME's 23090c6).</b> Before any body decode the frame
 * passes: physical bounds, the schema id and wire version gate, the known-template table, a root block of exactly
 * the template's length at the header's version, group entries of exactly their length at that version, and a frame
 * that ends exactly where its last field or group entry ends (no trailing byte). The root and group-entry lengths are
 * those of the header's version ({@link MoneySchemaLayout}), never the jar's compiled ones, so a valid frame of any
 * version in the jar range is accepted and one that differs from its version's layout by a single byte is not.
 * The gate runs on log apply, on every member and on every replay (Aeron appends ingress without reading it), so
 * every member must judge a frame alike: a change to what it accepts is a member compatibility generation change
 * ({@link CoreMemberCompat}, g3.0 for the exact layout), never a level within one, and a new generation starts from a
 * clean genesis.
 *
 * <p><b>A refused frame never stops the cluster.</b> A foreign schema, a version outside the range or above the
 * recorded ceiling, an unknown template and a frame of another shape are counted, logged (sampled) and answered to the
 * session that sent them with the ORIGIN {@code OrderReject{INVALID}} naming the template (GATEWAY, ADMIN, TOOL and
 * TREASURY sessions; a FORWARDER or BRIDGE feed takes no ORIGIN reply and resends from its cursor). Nothing is
 * applied; the reply changes no replicated state.</p>
 *
 * <p>Enum bytes are read RAW and range-checked
 * so an out-of-range byte is a deterministic drop, never an {@code IllegalArgumentException} out of a
 * generated accessor. Decoders wrap a view limited to the frame, so stale bytes in the backing receive
 * buffer cannot become money. Everything dropped here is counted (node-local diagnostics, never
 * replicated truth; identical bytes drop identically on every replica, so consensus is unaffected).</p>
 *
 * <p>Once a decoded command has entered the engine ({@code applying = true}) any {@code RuntimeException}
 * or {@code Error} is an APPLICATION FAULT: the demuxer latches, refuses every later dispatch, and
 * rethrows so the service closes readiness and halts. A partially applied command must never become an
 * applied prefix; recovery is a fresh process restoring verified state and replaying the log.</p>
 */
public final class CoreSbeDemuxer {

    /**
     * The wire identity every ingress frame must carry. The version gate is a RANGE,
     * {@code [MIN_SUPPORTED_SCHEMA_VERSION, EXPECTED_SCHEMA_VERSION]}, under the recorded wire ceiling: a frame above
     * the recorded {@code CoreConfig.maxWireVersion} is dropped by every member from the header alone, before this
     * jar's range is consulted ({@link WireCeiling#gate}), so members on different jars treat it alike. Before a
     * CoreConfig is recorded the ceiling is {@link #MIN_SUPPORTED_SCHEMA_VERSION} in every build ({@link #ceiling}).
     */
    static final int EXPECTED_SCHEMA_ID = MessageHeaderDecoder.SCHEMA_ID;
    static final int EXPECTED_SCHEMA_VERSION = MessageHeaderDecoder.SCHEMA_VERSION;
    /**
     * The floor of the jar range: money schema 15, the only schema a genesis records (member compatibility g10.0). It is a
     * jar constant, so two jars with different floors would apply and drop the same frame: it changes only together with
     * a member compatibility generation change, which means a clean genesis. It is also the ceiling while nothing is
     * recorded. A literal on purpose, never derived from
     * the generated version.
     */
    static final int MIN_SUPPORTED_SCHEMA_VERSION = 15;

    private static final int HEADER = MessageHeaderDecoder.ENCODED_LENGTH;
    private static final int GROUP_HEADER = 4;
    /** Schema group ids of the grouped ingress templates (the {@code id} of each {@code group} element). */
    private static final int TRADES_GROUP = 20;
    private static final int MARKETS_GROUP = 10;
    private static final int ASSETS_GROUP = 11;
    private static final int RELEASES_GROUP = 20;
    private static final int PRICES_GROUP = 20;
    private static final int CHECKS_GROUP = 20;
    private static final int NEW_ASSETS_GROUP = 30;

    private final CoreEngine engine;
    private final MessageHeaderDecoder headerDecoder = new MessageHeaderDecoder();
    /** The frame view: decoders see exactly [offset, offset + length), never the backing buffer. */
    private final UnsafeBuffer frame = new UnsafeBuffer();

    private final DepositDecoder depositDecoder = new DepositDecoder();
    private final WithdrawDecoder withdrawDecoder = new WithdrawDecoder();
    private final QueryFeedPositionDecoder queryFeedPositionDecoder = new QueryFeedPositionDecoder();
    private final SetMoneyJournalDecoder setMoneyJournalDecoder = new SetMoneyJournalDecoder();
    private final RequestHaltStateDecoder haltStateDecoder = new RequestHaltStateDecoder();
    private final RequestLedgerPageDecoder ledgerPageDecoder = new RequestLedgerPageDecoder();

    private final DepositCommand depositCommand = new DepositCommand();
    private final WithdrawCommand withdrawCommand = new WithdrawCommand();
    private final SetMoneyJournalCommand setMoneyJournalCommand = new SetMoneyJournalCommand();

    // Ingress-reject counters. Plain longs: written only on the cluster service thread, read by the
    // /metrics scraper. NOT replicated, NOT snapshotted: pure local observability.
    private long schemaRejectCount;    // header schemaId/version outside this build's supported set
    private long aboveCeilingDropCount; // header version above the recorded wire ceiling
    private long decodeRejectCount;    // frame bounds / group bounds / invalid enum or field byte
    private long unknownTemplateCount; // templateId not in this schema at all
    private long unhandledTemplateCount; // in the schema, not served by this build
    private long unconfiguredRefusedCount; // money and order commands refused before the genesis CoreConfig
    private long frameShapeRejectCount; // known template, version in range, but not exactly its version's layout
    private long refusalRepliesCount;   // ORIGIN OrderReject{INVALID} answers to refused frames
    private long applyErrorCount;
    // Service-thread only. Once a command may have partially applied, this instance cannot establish
    // another applied prefix. Decode-only poison never enters this state.
    private boolean applying;
    private boolean applyFailed;

    /**
     * The highest header version this jar accepts: {@link #EXPECTED_SCHEMA_VERSION} in production. A field, not the
     * constant, only so a test can stand in for a later or an earlier jar; the ceiling rule never reads it.
     */
    private int maxSupportedVersion;

    /** The group-entry length of a template's group at a header version: {@link MoneySchemaLayout#entryLength}. */
    @FunctionalInterface
    interface EntryLengths {
        int entryLength(int templateId, int groupId, int version);
    }

    /**
     * {@link MoneySchemaLayout#entryLength} in production. A field only so a test can stand in for a schema in which a
     * grouped ingress entry grew between two versions; the bounds rule itself never changes.
     */
    private EntryLengths entryLengths = MoneySchemaLayout::entryLength;

    /** Test seam: the group-entry lengths of a stand-in schema. */
    void setEntryLengthsForTest(final EntryLengths lengths) {
        this.entryLengths = lengths;
    }

    public CoreSbeDemuxer(CoreEngine engine) {
        this(engine, EXPECTED_SCHEMA_VERSION);
    }

    /** Test seam: a demuxer that accepts header versions up to {@code maxSupportedVersion}. */
    CoreSbeDemuxer(CoreEngine engine, int maxSupportedVersion) {
        this.engine = engine;
        this.maxSupportedVersion = maxSupportedVersion;
    }

    /** Test seam: stand this demuxer in for a jar whose highest supported version is {@code maxSupportedVersion}. */
    void setMaxSupportedVersionForTest(final int maxSupportedVersion) {
        this.maxSupportedVersion = maxSupportedVersion;
    }

    /** The highest header version this jar accepts. */
    public int maxSupportedVersion() {
        return maxSupportedVersion;
    }

    /**
     * The wire ceiling frames are judged by: the recorded one, and the generation's lowest version while nothing is
     * recorded. Judged by the jar's range then, one build would drop the genesis (or a session's registration) that the
     * next one applies.
     */
    static long ceiling(final long recordedMaxWireVersion) {
        return recordedMaxWireVersion == 0L ? MIN_SUPPORTED_SCHEMA_VERSION : recordedMaxWireVersion;
    }

    /**
     * The header verdict of every ingress frame, from the header and the replicated ceiling alone: another schema id is
     * out of range; then {@link WireCeiling#gate} (above the {@link #ceiling}, then this jar's range). 
     */
    private static WireCeiling.Verdict headerVerdict(final int schemaId, final int version, final long recordedMaxWireVersion,
                                             final int maxSupportedVersion) {
        return schemaId != EXPECTED_SCHEMA_ID ? WireCeiling.Verdict.DROP_OUT_OF_RANGE
                : WireCeiling.gate(version, ceiling(recordedMaxWireVersion), MIN_SUPPORTED_SCHEMA_VERSION,
                        maxSupportedVersion);
    }

    /**
     * Is this templateId one of the read-only QUERY commands? A query mutates nothing and emits only
     * reply frames, to the asking session. Kept next to the dispatch switch so a new query message cannot be added to one
     * without the other.
     */
    public static boolean isQuery(final int templateId) {
        switch (templateId) {
            case QueryFeedPositionDecoder.TEMPLATE_ID:
            case RequestLedgerPageDecoder.TEMPLATE_ID:
            case RequestHaltStateDecoder.TEMPLATE_ID:
            case RequestOrderSnapshotDecoder.TEMPLATE_ID:
            case RequestPendingDispatchDecoder.TEMPLATE_ID:
            case RequestOrderEventsDecoder.TEMPLATE_ID:
            case RequestUserBalancesDecoder.TEMPLATE_ID:
            case RequestCoreConfigDecoder.TEMPLATE_ID:
            case RequestExchangeHoldDecoder.TEMPLATE_ID:
                return true;
            default:
                return false;
        }
    }

    /**
     * The root block length of an ingress frame of {@code templateId} under a {@code version} header: the root of that
     * template at that version ({@link MoneySchemaLayout#blockLength}). A frame's declared block must equal it exactly:
     * shorter or longer by one byte is refused. {@code -1} for a templateId that is not an ingress template of this
     * schema, or one the header's version does not define yet.
     */
    static int blockLength(final int templateId, final int version) {
        return isIngressTemplate(templateId) ? MoneySchemaLayout.blockLength(templateId, version) : -1;
    }

    /** {@link #blockLength(int, int)} at this jar's own version (test fixtures that build this jar's frames). */
    static int blockLength(final int templateId) {
        return blockLength(templateId, EXPECTED_SCHEMA_VERSION);
    }

    /** The templates this schema defines for ingress: the ones the bounds rule knows. */
    static boolean isIngressTemplate(final int templateId) {
        switch (templateId) {
            case DepositDecoder.TEMPLATE_ID:                return true;
            case WithdrawDecoder.TEMPLATE_ID:               return true;
            case QueryFeedPositionDecoder.TEMPLATE_ID:      return true;
            case RequestLedgerPageDecoder.TEMPLATE_ID:      return true;
            case RequestHaltStateDecoder.TEMPLATE_ID:       return true;
            case SetMoneyJournalDecoder.TEMPLATE_ID:        return true;
            case CreateOrderDecoder.TEMPLATE_ID:            return true;
            case CancelOrderDecoder.TEMPLATE_ID:            return true;
            case AmendOrderDecoder.TEMPLATE_ID:             return true;
            case RequestOrderSnapshotDecoder.TEMPLATE_ID:   return true;
            case MarketTickDecoder.TEMPLATE_ID:             return true;
            case MeJournalTradeDecoder.TEMPLATE_ID:         return true;
            case MeJournalTradeBatchDecoder.TEMPLATE_ID:    return true;
            case MeJournalTerminalDecoder.TEMPLATE_ID:      return true;
            case MeCommandOutcomeDecoder.TEMPLATE_ID:       return true;
            case RequestPendingDispatchDecoder.TEMPLATE_ID: return true;
            case CoreConfigDecoder.TEMPLATE_ID:             return true;
            case RiskConfigSetDecoder.TEMPLATE_ID:          return true;
            case CircuitBreakerDecoder.TEMPLATE_ID:         return true;
            case OrderEntryGateDecoder.TEMPLATE_ID:         return true;
            case QuarantineOrderDecoder.TEMPLATE_ID:        return true;
            case RegisterSessionDecoder.TEMPLATE_ID:        return true;
            // v7: defined and bounds-checked here, served by the feed and release rules.
            case FeedHaltDecoder.TEMPLATE_ID:               return true;
            case MeCommandReleaseDecoder.TEMPLATE_ID:       return true;
            case MeEngineConfigDecoder.TEMPLATE_ID:         return true;
            case FeedLatchClearDecoder.TEMPLATE_ID:         return true;
            // v8: the gateway queries and the limits record.
            case RequestOrderEventsDecoder.TEMPLATE_ID:     return true;
            case RequestUserBalancesDecoder.TEMPLATE_ID:    return true;
            case RequestCoreConfigDecoder.TEMPLATE_ID:      return true;
            case CoreLimitsSetDecoder.TEMPLATE_ID:          return true;
            case ReferencePricesDecoder.TEMPLATE_ID:        return true;
            case ReferencePriceConfigSetDecoder.TEMPLATE_ID: return true;
            // v14: the start check, and a market added to a running exchange.
            case StartCheckReportDecoder.TEMPLATE_ID:       return true;
            case StartCheckPassDecoder.TEMPLATE_ID:         return true;
            case AddMarketDecoder.TEMPLATE_ID:              return true;
            case MeMarketAddedDecoder.TEMPLATE_ID:          return true;
            // v15: the lock of an account, an ADMIN's cancel, and an exchange that is held and then sealed.
            case SetAccountLockDecoder.TEMPLATE_ID:         return true;
            case AdminCancelOrderDecoder.TEMPLATE_ID:       return true;
            case ExchangeHoldDecoder.TEMPLATE_ID:           return true;
            case ExchangeSealDecoder.TEMPLATE_ID:           return true;
            case RequestExchangeHoldDecoder.TEMPLATE_ID:    return true;
            default: return false;
        }
    }

    /** Leader-local transport effects of replicated session decisions; set by the service. */
    public interface TransportHooks {
        TransportHooks NONE = new TransportHooks() {
            public void onSessionRegistered(long sessionId, int channelMask, boolean resumable) { }
            public void onSessionRejected(long sessionId) { }
        };

        void onSessionRegistered(long sessionId, int channelMask, boolean resumable);

        void onSessionRejected(long sessionId);
    }

    private TransportHooks hooks = TransportHooks.NONE;

    public void setTransportHooks(final TransportHooks hooks) {
        this.hooks = hooks == null ? TransportHooks.NONE : hooks;
    }

    // ---- (K6): the class-mask table, one int of class bits per templateId; zero allocation ----
    private static final int BIT_GATEWAY = 1 << SessionClass.GATEWAY.value();
    private static final int BIT_FORWARDER = 1 << SessionClass.FORWARDER.value();
    private static final int BIT_BRIDGE = 1 << SessionClass.BRIDGE.value();
    private static final int BIT_ADMIN = 1 << SessionClass.ADMIN.value();
    private static final int BIT_TOOL = 1 << SessionClass.TOOL.value();
    private static final int BIT_TREASURY = 1 << SessionClass.TREASURY.value();
    private static final int BIT_PRICE = 1 << SessionClass.PRICE.value();
    private static final int BIT_PROJECTOR = 1 << SessionClass.PROJECTOR.value();
    // PRICE (8) and PROJECTOR (9) send RegisterSession and one template of their own, nothing else, so ANY_CLASS holds
    // neither. REPLICA (7, money-schema v7) has no bit in any template's mask, ANY_CLASS included: every ingress but
    // RegisterSession (judged by the registry, never by this table) from a REPLICA session is UNAUTHORIZED_CLASS.
    private static final int ANY_CLASS = BIT_GATEWAY | BIT_FORWARDER | BIT_BRIDGE | BIT_ADMIN | BIT_TOOL | BIT_TREASURY;
    private static final int[] CLASS_MASK = new int[256];
    /** Templates a production-class session may send BEFORE it has registered (queries and the registration itself). */
    private static final boolean[] PRE_REGISTRATION = new boolean[256];
    /** Templates whose body carries a userId the session's scope must allow. */
    private static final boolean[] USER_SCOPED = new boolean[256];
    /** Queries whose answer covers every user, so only a key that may act for any user may send them. */
    private static final boolean[] ALL_USERS = new boolean[256];
    /** Templates that start with a correlationId (echoed on the ORIGIN reject). */
    private static final boolean[] HAS_CORRELATION = new boolean[256];

    static {
        CLASS_MASK[DepositDecoder.TEMPLATE_ID] = BIT_TREASURY | BIT_ADMIN | BIT_TOOL;
        CLASS_MASK[WithdrawDecoder.TEMPLATE_ID] = BIT_TREASURY | BIT_ADMIN | BIT_TOOL;
        CLASS_MASK[QueryFeedPositionDecoder.TEMPLATE_ID] = ANY_CLASS;
        CLASS_MASK[RequestLedgerPageDecoder.TEMPLATE_ID] = BIT_ADMIN | BIT_TOOL;
        CLASS_MASK[RequestHaltStateDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[SetMoneyJournalDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[CreateOrderDecoder.TEMPLATE_ID] = BIT_GATEWAY;
        CLASS_MASK[CancelOrderDecoder.TEMPLATE_ID] = BIT_GATEWAY | BIT_ADMIN; // ADMIN: the exit from a quarantine, never a user's cancel
        CLASS_MASK[AmendOrderDecoder.TEMPLATE_ID] = BIT_GATEWAY;
        CLASS_MASK[RequestOrderSnapshotDecoder.TEMPLATE_ID] = BIT_GATEWAY | BIT_ADMIN;
        CLASS_MASK[MarketTickDecoder.TEMPLATE_ID] = BIT_FORWARDER;
        CLASS_MASK[MeJournalTradeDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[MeJournalTradeBatchDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[MeJournalTerminalDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[MeCommandOutcomeDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[RequestPendingDispatchDecoder.TEMPLATE_ID] = BIT_FORWARDER;
        CLASS_MASK[CoreConfigDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[RiskConfigSetDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[CircuitBreakerDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[OrderEntryGateDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[QuarantineOrderDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[RegisterSessionDecoder.TEMPLATE_ID] = ANY_CLASS | BIT_PRICE | BIT_PROJECTOR;
        // v7: feed templates 66-68 are BRIDGE (registration required), the latch exit 76 is ADMIN.
        CLASS_MASK[FeedHaltDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[MeCommandReleaseDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[MeEngineConfigDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[FeedLatchClearDecoder.TEMPLATE_ID] = BIT_ADMIN;
        // v8: the three gateway queries are GATEWAY or ADMIN (registration required for a gateway); the limits record
        // is ADMIN. The FORWARDER, BRIDGE, TOOL and TREASURY classes get none of them.
        CLASS_MASK[RequestOrderEventsDecoder.TEMPLATE_ID] = BIT_GATEWAY | BIT_ADMIN;
        CLASS_MASK[RequestUserBalancesDecoder.TEMPLATE_ID] = BIT_GATEWAY | BIT_ADMIN;
        CLASS_MASK[RequestCoreConfigDecoder.TEMPLATE_ID] = BIT_GATEWAY | BIT_ADMIN;
        CLASS_MASK[CoreLimitsSetDecoder.TEMPLATE_ID] = BIT_ADMIN;
        // v14: a start check report is judged by its part as well (partAllowed).
        CLASS_MASK[ReferencePricesDecoder.TEMPLATE_ID] = BIT_PRICE;
        CLASS_MASK[ReferencePriceConfigSetDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[StartCheckReportDecoder.TEMPLATE_ID] = BIT_FORWARDER | BIT_PROJECTOR;
        CLASS_MASK[StartCheckPassDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[AddMarketDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[MeMarketAddedDecoder.TEMPLATE_ID] = BIT_BRIDGE;
        CLASS_MASK[SetAccountLockDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[AdminCancelOrderDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[ExchangeHoldDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[ExchangeSealDecoder.TEMPLATE_ID] = BIT_ADMIN;
        CLASS_MASK[RequestExchangeHoldDecoder.TEMPLATE_ID] = BIT_ADMIN;
        PRE_REGISTRATION[QueryFeedPositionDecoder.TEMPLATE_ID] = true;
        PRE_REGISTRATION[RegisterSessionDecoder.TEMPLATE_ID] = true;
        for (final int t : new int[] {DepositDecoder.TEMPLATE_ID, WithdrawDecoder.TEMPLATE_ID,
                CreateOrderDecoder.TEMPLATE_ID, CancelOrderDecoder.TEMPLATE_ID, AmendOrderDecoder.TEMPLATE_ID,
                RequestOrderSnapshotDecoder.TEMPLATE_ID, RequestUserBalancesDecoder.TEMPLATE_ID,
                SetAccountLockDecoder.TEMPLATE_ID, AdminCancelOrderDecoder.TEMPLATE_ID}) {
            USER_SCOPED[t] = true;
        }
        ALL_USERS[RequestOrderEventsDecoder.TEMPLATE_ID] = true;
        ALL_USERS[RequestLedgerPageDecoder.TEMPLATE_ID] = true;
        ALL_USERS[RequestPendingDispatchDecoder.TEMPLATE_ID] = true;
        // v7: 66 FeedHalt and 76 FeedLatchClear start with a correlationId; 67, 68 and 69 do not (correlationIdOf = 0).
        for (final int t : new int[] {1, 2, 7, 32, 50, 51, 52, 53, 54, 55, 56, 65, 66, 70, 71, 72, 73, 74, 76, 77, 78, 79,
                80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90}) {
            HAS_CORRELATION[t] = true;
        }
    }

    /** Classes that must RegisterSession before anything but a query: the production consumers. */
    private static boolean requiresRegistration(final SessionClass c) {
        return c == SessionClass.GATEWAY || c == SessionClass.FORWARDER || c == SessionClass.BRIDGE
                || c == SessionClass.PRICE || c == SessionClass.PROJECTOR;
    }

    private final StartCheckReportDecoder startCheckReportDecoder = new StartCheckReportDecoder();
    private final StartCheckPassDecoder startCheckPassDecoder = new StartCheckPassDecoder();
    private final AddMarketDecoder addMarketDecoder = new AddMarketDecoder();
    private final MeMarketAddedDecoder meMarketAddedDecoder = new MeMarketAddedDecoder();
    private final AdminCancelOrderDecoder adminCancelOrderDecoder = new AdminCancelOrderDecoder();
    private final SetAccountLockDecoder setAccountLockDecoder = new SetAccountLockDecoder();
    private final ExchangeHoldDecoder exchangeHoldDecoder = new ExchangeHoldDecoder();
    private final ExchangeSealDecoder exchangeSealDecoder = new ExchangeSealDecoder();
    private final RequestExchangeHoldDecoder requestExchangeHoldDecoder = new RequestExchangeHoldDecoder();
    private final RegisterSessionDecoder registerSessionDecoder = new RegisterSessionDecoder();
    private final CreateOrderDecoder createOrderDecoder = new CreateOrderDecoder();
    private final CancelOrderDecoder cancelOrderDecoder = new CancelOrderDecoder();
    private final MarketTickDecoder marketTickDecoder = new MarketTickDecoder();
    private final RiskConfigSetDecoder riskConfigSetDecoder = new RiskConfigSetDecoder();
    private final CircuitBreakerDecoder circuitBreakerDecoder = new CircuitBreakerDecoder();
    private final ReferencePricesDecoder referencePricesDecoder = new ReferencePricesDecoder();
    private final ReferencePriceConfigSetDecoder referencePriceConfigSetDecoder = new ReferencePriceConfigSetDecoder();
    private final ReferencePriceConfigSetCommand referencePriceConfigSetCommand = new ReferencePriceConfigSetCommand();
    // order lifecycle
    private final AmendOrderDecoder amendOrderDecoder = new AmendOrderDecoder();
    private final RequestOrderSnapshotDecoder requestOrderSnapshotDecoder = new RequestOrderSnapshotDecoder();
    private final MeJournalTradeDecoder meJournalTradeDecoder = new MeJournalTradeDecoder();
    private final MeJournalTradeBatchDecoder meJournalTradeBatchDecoder = new MeJournalTradeBatchDecoder();
    private final MeJournalTerminalDecoder meJournalTerminalDecoder = new MeJournalTerminalDecoder();
    private final MeCommandOutcomeDecoder meCommandOutcomeDecoder = new MeCommandOutcomeDecoder();
    private final RequestPendingDispatchDecoder requestPendingDispatchDecoder = new RequestPendingDispatchDecoder();
    private final QuarantineOrderDecoder quarantineOrderDecoder = new QuarantineOrderDecoder();
    private final CoreConfigDecoder coreConfigDecoder = new CoreConfigDecoder();
    // (v7), decoded for range checks only
    private final FeedHaltDecoder feedHaltDecoder = new FeedHaltDecoder();
    private final MeEngineConfigDecoder meEngineConfigDecoder = new MeEngineConfigDecoder();
    private final FeedLatchClearDecoder feedLatchClearDecoder = new FeedLatchClearDecoder();
    private final RequestOrderEventsDecoder requestOrderEventsDecoder = new RequestOrderEventsDecoder();
    private final RequestUserBalancesDecoder requestUserBalancesDecoder = new RequestUserBalancesDecoder();
    private final RequestCoreConfigDecoder requestCoreConfigDecoder = new RequestCoreConfigDecoder();
    private final CoreLimitsSetDecoder coreLimitsSetDecoder = new CoreLimitsSetDecoder();
    private final AmendOrderCommand amendOrderCommand = new AmendOrderCommand();
    private final CreateOrderCommand createOrderCommand = new CreateOrderCommand();
    private final CancelOrderCommand cancelOrderCommand = new CancelOrderCommand();
    private final RiskConfigSetCommand riskConfigSetCommand = new RiskConfigSetCommand();
    private final OrderEntryGateDecoder orderEntryGateDecoder = new OrderEntryGateDecoder();
    /** A session this registry never saw (or whose principal was unreadable): authorises nothing. */
    private final SessionAuthority unknownSession = new SessionAuthority(-2L, null);
    // The reusable 64 and 67 views (zero allocation on the feed path)
    private final com.openexchange.core.application.engine.order.MeOutcomeView outcomeView =
            new com.openexchange.core.application.engine.order.MeOutcomeView();
    private final com.openexchange.core.application.engine.order.MeReleaseView releaseView =
            new com.openexchange.core.application.engine.order.MeReleaseView();
    // Node-local BRIDGE lane table (at most LANES), the highest journalSeq each lane delivered
    static final int LANES = 8;
    private final long[] laneSession = new long[LANES];
    private final long[] laneHighest = new long[LANES];
    private int laneCount;
    /** The highest journalSeq of the feed frame being handled (0 = none); set by the feed handlers. */
    private long frameJournalSeq;

    /**
     * Dispatch a frame from a cluster session: the frame gate, then the session's authority (class mask,
     * registration-first for production classes, user scope), then the handler. Every authority failure is
     * a deterministic ORIGIN OrderReject naming the template, counted, never a mutation or a fence event.
     */
    public void dispatch(final long sessionId, final DirectBuffer buffer, final int offset, final int length,
                         final long timestamp) {
        final SessionAuthority authority = engine.sessions().get(sessionId);
        dispatchChecked(authority == null ? unknownSession : authority, buffer, offset, length, timestamp);
    }

    /** Commands refused for session authority (class, user scope, registration). */
    public long unauthorisedCount() {
        return engine.getUnauthorisedCount();
    }

    /**
     * Dispatch under the TRUSTED authority (every class, every user): in-process tests and tools only.
     * The service never calls this; it dispatches by session id.
     */
    public void dispatchTrusted(final DirectBuffer buffer, final int offset, final int length, final long timestamp) {
        dispatchChecked(SessionAuthority.TRUSTED, buffer, offset, length, timestamp);
    }

    private void dispatchChecked(final SessionAuthority authority, final DirectBuffer buffer, final int offset,
                                 final int length, final long timestamp) {
        if (applyFailed) {
            throw new IllegalStateException("Ingress application already failed; restart required");
        }
        // 1. Physical bounds: explicit, so they stay effective with Agrona bounds checks disabled.
        if (offset < 0 || length < HEADER || offset > buffer.capacity() || length > buffer.capacity() - offset) {
            rejectFrameBounds();
            return;
        }
        frame.wrap(buffer, offset, length);
        headerDecoder.wrap(frame, 0);

        // 2. Header gate, before any body decode: a stale or foreign frame never reaches an accessor. The schema id
        //    first, then the wire gate: above the recorded ceiling is decided from the header and the replicated
        //    ceiling only, so every member drops the frame whatever its jar; then this jar's own range.
        final int schemaId = headerDecoder.schemaId();
        final int version = headerDecoder.version();
        final WireCeiling.Verdict verdict = headerVerdict(schemaId, version,
                engine.coreConfig().recordedMaxWireVersion(), maxSupportedVersion);
        if (verdict == WireCeiling.Verdict.DROP_ABOVE_CEILING) {
            final long n = ++aboveCeilingDropCount;
            if (shouldLogReject(n)) {
                System.err.println("INGRESS REFUSED (above ceiling): templateId=" + headerDecoder.templateId()
                        + " version=" + version + (engine.coreConfig().configured() ? " is above the recorded maxWireVersion="
                        : " is above the wire version before a CoreConfig, ")
                        + ceiling(engine.coreConfig().recordedMaxWireVersion()) + " session=" + authority.sessionId()
                        + "; aboveCeilingDrops=" + n);
            }
            replyRefused(authority, headerDecoder.templateId(), version);
            return;
        }
        if (verdict != WireCeiling.Verdict.ACCEPT) {
            final long n = ++schemaRejectCount;
            if (shouldLogReject(n)) {
                System.err.println("INGRESS REFUSED (schema): schemaId=" + schemaId + " version=" + version
                        + " templateId=" + headerDecoder.templateId() + " session=" + authority.sessionId()
                        + "; this build speaks schemaId=" + EXPECTED_SCHEMA_ID + " version "
                        + MIN_SUPPORTED_SCHEMA_VERSION + ".." + maxSupportedVersion + "; schemaRejects=" + n);
            }
            replyRefused(authority, headerDecoder.templateId(), version);
            return;
        }

        // 3. Known template, and a declared block of exactly the root of the header's version, inside the frame.
        final int templateId = headerDecoder.templateId();
        final int root = blockLength(templateId, version);
        if (root < 0) {
            final long n = ++unknownTemplateCount;
            if (shouldLogReject(n)) {
                System.err.println("INGRESS REFUSED (unknown template): templateId=" + templateId + " version="
                        + version + " length=" + length + " session=" + authority.sessionId()
                        + "; unknownTemplates=" + n);
            }
            replyRefused(authority, templateId, 0L);
            return;
        }
        final int block = headerDecoder.blockLength();
        if (block != root || block > length - HEADER) {
            refuseShape(authority, templateId, "block length " + block + " (version " + version + " root is " + root
                    + ", frame length " + length + ")", block);
            return;
        }
        // 4. Groups (entries of exactly their length at the header's version), then the frame ends exactly where the
        //    last field or entry ends: a trailing byte is refused like a short frame.
        final int end = frameEnd(templateId, version, HEADER + block, length);
        if (end != length) {
            refuseShape(authority, templateId, end < 0 ? "group shape (frame length " + length + ")"
                    : "frame length " + length + " (the message ends at " + end + ")", length);
            return;
        }

        // 5. Session authority (K6): class mask, registration-first, user scope. RegisterSession itself is
        //    judged by the registry (so a session with no usable principal gets a REJECTED ack, not silence).
        if (!authority.isTrusted() && templateId != RegisterSessionDecoder.TEMPLATE_ID) {
            // Order (hardening B3.4): registration first, then class, then user scope.
            if (requiresRegistration(authority.sessionClass()) && !authority.isRegistered()
                    && !PRE_REGISTRATION[templateId]) {
                engine.rejectUnauthorised(templateId, correlationIdOf(templateId), userIdOf(templateId),
                        CoreRejectReason.UNREGISTERED_SESSION, authority.sessionId());
                return;
            }
            if ((CLASS_MASK[templateId] & authority.classBit()) == 0) {
                engine.rejectUnauthorised(templateId, correlationIdOf(templateId), userIdOf(templateId),
                        CoreRejectReason.UNAUTHORIZED_CLASS, authority.sessionClass().value());
                return;
            }
            if (templateId == StartCheckReportDecoder.TEMPLATE_ID && !partAllowed(authority.sessionClass())) {
                engine.rejectUnauthorised(templateId, correlationIdOf(templateId), 0L,
                        CoreRejectReason.UNAUTHORIZED_CLASS, authority.sessionClass().value());
                return;
            }
            if (USER_SCOPED[templateId]) {
                final long userId = userIdOf(templateId);
                if (!authority.allowsUser(userId)) {
                    engine.rejectUnauthorised(templateId, correlationIdOf(templateId), userId,
                            CoreRejectReason.NOT_OWNER, userId);
                    return;
                }
            }
            // The order-event replay, the balance snapshot, the hold snapshot and the pending dispatch replay are
            // exchange-wide (every user's rows), so only a key that may act for any user may read them; a
            // user-scoped key owns no such stream.
            if (ALL_USERS[templateId] && !authority.principal().anyUser()) {
                engine.rejectUnauthorised(templateId, correlationIdOf(templateId), 0L, CoreRejectReason.NOT_OWNER, 0L);
                return;
            }
        }

        // 5b. No behaviour runs before the genesis CoreConfig is recorded: every money and order command is refused
        //     until then (nothing moves). Allowed before it: the CoreConfig itself, RegisterSession, the read-only
        //     queries and SetMoneyJournal (the genesis arms the journal first; arming moves nothing). A feed frame
        //     (MarketTick included) is counted and dropped without a reply (a FORWARDER/BRIDGE resends from its
        //     cursor); every other command gets the ORIGIN OrderReject{GATE_CLOSED} (the global gate is
        //     SUSPENDED/GENESIS until the genesis opens it).
        if (!engine.configured() && !servedBeforeConfig(templateId)) {
            refuseUnconfigured(templateId);
            return;
        }

        // 5c. A held or a sealed exchange: what the table refuses or drops for the whole template ends here.
        if (engine.refusedByHold(templateId, correlationIdOf(templateId), timestamp)) {
            return;
        }

        // 6. Body decode and apply. Decode poison (IAE/IOOBE before any application callback) is dropped
        //    deterministically; any failure after `applying = true` latches and escapes to the service.
        frameJournalSeq = 0L;
        final int heldMissing = engine.heldMissing();
        engine.sender(authority);
        try {
            switch (templateId) {
                case DepositDecoder.TEMPLATE_ID:                handleDeposit(authority, timestamp); break;
                case WithdrawDecoder.TEMPLATE_ID:               handleWithdraw(authority, timestamp); break;
                case CreateOrderDecoder.TEMPLATE_ID:            handleCreateOrder(timestamp); break;
                case CancelOrderDecoder.TEMPLATE_ID:            handleCancelOrder(authority, timestamp); break;
                case MarketTickDecoder.TEMPLATE_ID:             handleMarketTick(timestamp); break;
                case RiskConfigSetDecoder.TEMPLATE_ID:          handleRiskConfigSet(timestamp); break;
                case CircuitBreakerDecoder.TEMPLATE_ID:         handleCircuitBreaker(timestamp); break;
                case ReferencePricesDecoder.TEMPLATE_ID:        handleReferencePrices(authority, timestamp); break;
                case ReferencePriceConfigSetDecoder.TEMPLATE_ID: handleReferencePriceConfigSet(timestamp); break;
                case AmendOrderDecoder.TEMPLATE_ID:             handleAmendOrder(timestamp); break;
                case RequestOrderSnapshotDecoder.TEMPLATE_ID:   handleRequestOrderSnapshot(authority); break;
                case MeJournalTradeDecoder.TEMPLATE_ID:         handleMeJournalTrade(timestamp); break;
                case MeJournalTradeBatchDecoder.TEMPLATE_ID:    handleMeJournalTradeBatch(timestamp); break;
                case MeJournalTerminalDecoder.TEMPLATE_ID:      handleMeJournalTerminal(timestamp); break;
                case MeCommandOutcomeDecoder.TEMPLATE_ID:       handleMeCommandOutcome(timestamp); break;
                case RequestPendingDispatchDecoder.TEMPLATE_ID: handleRequestPendingDispatch(); break;
                case QuarantineOrderDecoder.TEMPLATE_ID:        handleQuarantineOrder(timestamp); break;
                case CoreConfigDecoder.TEMPLATE_ID:             handleCoreConfig(timestamp); break;
                case QueryFeedPositionDecoder.TEMPLATE_ID:      handleQueryFeedPosition(); break;
                case RequestLedgerPageDecoder.TEMPLATE_ID:   handleRequestLedgerPage(); break;
                case RequestHaltStateDecoder.TEMPLATE_ID:    handleRequestHaltState(); break;
                case SetMoneyJournalDecoder.TEMPLATE_ID:        handleSetMoneyJournal(timestamp); break;
                case RegisterSessionDecoder.TEMPLATE_ID:     handleRegisterSession(authority, timestamp); break;
                case OrderEntryGateDecoder.TEMPLATE_ID:      handleOrderEntryGate(timestamp); break;
                // v7: raw ranges validated, then served (section 7.2 row 1)
                case FeedHaltDecoder.TEMPLATE_ID:            handleFeedHalt(authority, timestamp); break;
                case MeCommandReleaseDecoder.TEMPLATE_ID:    handleMeCommandRelease(timestamp); break;
                case MeEngineConfigDecoder.TEMPLATE_ID:      handleMeEngineConfig(timestamp); break;
                case FeedLatchClearDecoder.TEMPLATE_ID:      handleFeedLatchClear(timestamp); break;
                case RequestOrderEventsDecoder.TEMPLATE_ID:  handleRequestOrderEvents(); break;
                case RequestUserBalancesDecoder.TEMPLATE_ID: handleRequestUserBalances(); break;
                case RequestCoreConfigDecoder.TEMPLATE_ID:   handleRequestCoreConfig(); break;
                case CoreLimitsSetDecoder.TEMPLATE_ID:       handleCoreLimitsSet(timestamp); break;
                case StartCheckReportDecoder.TEMPLATE_ID:    handleStartCheckReport(timestamp); break;
                case StartCheckPassDecoder.TEMPLATE_ID:      handleStartCheckPass(timestamp); break;
                case AddMarketDecoder.TEMPLATE_ID:           handleAddMarket(timestamp); break;
                case MeMarketAddedDecoder.TEMPLATE_ID:       handleMeMarketAdded(timestamp); break;
                case SetAccountLockDecoder.TEMPLATE_ID:      handleSetAccountLock(timestamp); break;
                case AdminCancelOrderDecoder.TEMPLATE_ID:    handleAdminCancelOrder(timestamp); break;
                case ExchangeHoldDecoder.TEMPLATE_ID:        handleExchangeHold(timestamp); break;
                case ExchangeSealDecoder.TEMPLATE_ID:        handleExchangeSeal(timestamp); break;
                case RequestExchangeHoldDecoder.TEMPLATE_ID: handleRequestExchangeHold(); break;
                default:
                    // Templates defined by this schema and not served by this build. Counted so a producer speaking
                    // ahead of this build is visible, never silent.
                    unhandled(authority, templateId);
                    break;
            }
            engine.announceMissing(heldMissing);
            if (isFeedTemplate(templateId)) {
                noteLane(authority); // node-local, after the apply (the cursor it compares against has moved)
            }
        } catch (final RuntimeException | Error failure) {
            if (!applying && (failure instanceof IllegalArgumentException
                    || failure instanceof IndexOutOfBoundsException)) {
                rejectDecode(failure.getClass().getSimpleName());
            } else {
                // Even IllegalArgumentException/IndexOutOfBoundsException can come from a publisher or a
                // mutated engine. Never relabel those as malformed wire input.
                applyFailed = true;
                final long n = ++applyErrorCount;
                System.err.println("INGRESS APPLY FAILED: templateId=" + templateId
                        + " type=" + failure.getClass().getName() + "; applyErrors=" + n
                        + "; restart required before any further application");
                throw failure;
            }
        } finally {
            applying = false;
        }
    }

    // ---- handlers: validate the raw bytes, THEN mark applying, THEN enter the engine ----

    /** The production money boundaries (GATEWAY, TREASURY) must carry a requestId (critic D5); tools may omit it. */
    private static boolean requestIdMandatory(final SessionAuthority authority) {
        return !authority.isTrusted() && (authority.sessionClass() == SessionClass.GATEWAY
                || authority.sessionClass() == SessionClass.TREASURY);
    }

    private void handleDeposit(final SessionAuthority authority, long timestamp) {
        depositDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int assetId = depositDecoder.assetId();
        if (!validAsset(assetId)) {
            rejectDecode("Deposit assetId " + assetId);
            return;
        }
        final long rh = depositDecoder.requestIdHigh();
        final long rl = depositDecoder.requestIdLow();
        if (rh == 0 && rl == 0 && requestIdMandatory(authority)) {
            applying = true;
            engine.rejectUnauthorised(DepositDecoder.TEMPLATE_ID, depositDecoder.correlationId(), depositDecoder.userId(),
                    CoreRejectReason.MISSING_REQUEST_ID, 0L);
            return;
        }
        depositCommand.reset();
        depositCommand.setCorrelationId(depositDecoder.correlationId());
        depositCommand.setUserId(depositDecoder.userId());
        depositCommand.setAssetId(assetId);
        depositCommand.setAmount(depositDecoder.amount());
        depositCommand.setRequestIdHigh(rh);
        depositCommand.setRequestIdLow(rl);
        applying = true;
        engine.applyCommand(CoreEngine.CMD_DEPOSIT, depositCommand, timestamp);
    }

    private void handleWithdraw(final SessionAuthority authority, long timestamp) {
        withdrawDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int assetId = withdrawDecoder.assetId();
        if (!validAsset(assetId)) {
            rejectDecode("Withdraw assetId " + assetId);
            return;
        }
        final long rh = withdrawDecoder.requestIdHigh();
        final long rl = withdrawDecoder.requestIdLow();
        if (rh == 0 && rl == 0 && requestIdMandatory(authority)) {
            applying = true;
            engine.rejectUnauthorised(WithdrawDecoder.TEMPLATE_ID, withdrawDecoder.correlationId(), withdrawDecoder.userId(),
                    CoreRejectReason.MISSING_REQUEST_ID, 0L);
            return;
        }
        withdrawCommand.reset();
        withdrawCommand.setCorrelationId(withdrawDecoder.correlationId());
        withdrawCommand.setUserId(withdrawDecoder.userId());
        withdrawCommand.setAssetId(assetId);
        withdrawCommand.setAmount(withdrawDecoder.amount());
        withdrawCommand.setRequestIdHigh(rh);
        withdrawCommand.setRequestIdLow(rl);
        withdrawCommand.setAdmin(!authority.isTrusted() && authority.sessionClass() == SessionClass.ADMIN);
        applying = true;
        engine.applyCommand(CoreEngine.CMD_WITHDRAW, withdrawCommand, timestamp);
    }

    // ---- order ingress (wire validity here, semantics in the order engine) ----

    private void handleCreateOrder(long timestamp) {
        createOrderDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int side = createOrderDecoder.sideRaw();
        final int type = createOrderDecoder.orderTypeRaw();
        final int tif = createOrderDecoder.timeInForceRaw();
        if (side < 0 || side > 1 || type < 0 || type > 6 || tif < 0 || tif > 3) {
            rejectDecode("CreateOrder side " + side + " type " + type + " tif " + tif);
            return;
        }
        final CreateOrderCommand c = createOrderCommand;
        c.reset();
        c.correlationId = createOrderDecoder.correlationId();
        c.userId = createOrderDecoder.userId();
        c.clientOrderIdHigh = createOrderDecoder.clientOrderIdHigh();
        c.clientOrderIdLow = createOrderDecoder.clientOrderIdLow();
        c.requestIdHigh = createOrderDecoder.requestIdHigh();
        c.requestIdLow = createOrderDecoder.requestIdLow();
        c.marketId = createOrderDecoder.marketId();
        c.side = side;
        c.orderType = type;
        c.timeInForce = tif;
        c.price = createOrderDecoder.price();
        c.quantity = createOrderDecoder.quantity();
        c.budget = createOrderDecoder.budget();
        c.stopPrice = createOrderDecoder.stopPrice();
        c.trailingDelta = createOrderDecoder.trailingDelta();
        c.displayQty = createOrderDecoder.displayQty();
        c.expiresAtUs = createOrderDecoder.expiresAtUs();
        c.flags = (int) frame.getInt(HEADER + CreateOrderDecoder.flagsEncodingOffset());
        applying = true;
        engine.orders().applyCreate(c, timestamp);
    }

    /** A GATEWAY session cancels its user's order; from an ADMIN session the same frame is the exit from a quarantine. */
    private void handleCancelOrder(final SessionAuthority authority, final long timestamp) {
        cancelOrderDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final CancelOrderCommand c = cancelOrderCommand;
        c.reset();
        c.correlationId = cancelOrderDecoder.correlationId();
        c.userId = cancelOrderDecoder.userId();
        c.orderId = cancelOrderDecoder.orderId();
        c.requestIdHigh = cancelOrderDecoder.requestIdHigh();
        c.requestIdLow = cancelOrderDecoder.requestIdLow();
        c.origClientOrderIdHigh = cancelOrderDecoder.origClientOrderIdHigh();
        c.origClientOrderIdLow = cancelOrderDecoder.origClientOrderIdLow();
        applying = true;
        if (!authority.isTrusted() && authority.sessionClass() == SessionClass.ADMIN) {
            final com.openexchange.core.application.engine.order.OrderEngine.ExitAnswer answer = engine.orders().applyQuarantineExit(c, timestamp);
            System.out.println("QUARANTINE EXIT: session=" + authority.sessionId() + " correlationId=" + c.correlationId
                    + " requestId=" + c.requestIdHigh + "/" + c.requestIdLow + " user=" + c.userId + " order=" + c.orderId
                    + " answer=" + (answer.result() == com.openexchange.core.application.engine.order.OrderEngine.ExitResult.REFUSED ? answer.reason() : "PENDING_CANCEL")
                    + " result=" + answer.result());
            return;
        }
        engine.orders().applyCancel(c, timestamp);
    }

    private void handleMarketTick(long timestamp) {
        marketTickDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.orders().applyMarketTick(marketTickDecoder.marketId(), marketTickDecoder.bookVersion(),
                marketTickDecoder.bestBid(), marketTickDecoder.bestAsk(), marketTickDecoder.lastTradePrice(),
                marketTickDecoder.lastTradeId(), marketTickDecoder.meEpoch(), timestamp);
    }

    private void handleRiskConfigSet(long timestamp) {
        riskConfigSetDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final RiskConfigSetCommand c = riskConfigSetCommand;
        c.reset();
        c.correlationId = riskConfigSetDecoder.correlationId();
        c.configVersion = riskConfigSetDecoder.configVersion();
        c.marketId = riskConfigSetDecoder.marketId();
        c.minQuantity = riskConfigSetDecoder.minQuantity();
        c.maxQuantity = riskConfigSetDecoder.maxQuantity();
        c.minNotional = riskConfigSetDecoder.minNotional();
        c.maxNotional = riskConfigSetDecoder.maxNotional();
        c.priceCollarBps = (int) riskConfigSetDecoder.priceCollarBps();
        c.maxOrdersPerSec = riskConfigSetDecoder.maxOrdersPerSec();
        c.maxOrdersPerMin = riskConfigSetDecoder.maxOrdersPerMin();
        c.maxOpenOrders = riskConfigSetDecoder.maxOpenOrders();
        c.maxPositionPerMarket = riskConfigSetDecoder.maxPositionPerMarket();
        c.marketBuySlippageBps = (int) riskConfigSetDecoder.marketBuySlippageBps();
        applying = true;
        engine.orders().applyRiskConfigSet(c, timestamp);
    }

    private void handleCircuitBreaker(long timestamp) {
        circuitBreakerDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int action = circuitBreakerDecoder.actionRaw();
        if (action < 0 || action > 1) {
            rejectDecode("CircuitBreaker action " + action);
            return;
        }
        applying = true;
        if (circuitBreakerDecoder.reason() != 0) {
            engine.orders().refuseCircuitBreakerReason(circuitBreakerDecoder.correlationId(), timestamp);
            return;
        }
        engine.orders().applyCircuitBreaker(circuitBreakerDecoder.correlationId(), circuitBreakerDecoder.marketId(),
                action == 1, timestamp);
    }

    // ---- the outside price ----

    /** ReferencePrices (81, PRICE): one malformed entry refuses the whole frame; else each entry is judged alone. */
    private void handleReferencePrices(final SessionAuthority authority, final long timestamp) {
        final ReferencePricesDecoder d = referencePricesDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final long correlationId = d.correlationId();
        final int malformed = malformedPrice(d.prices());
        if (malformed >= 0) {
            rejectDecode("ReferencePrices without entries, or entry " + malformed + " out of order or with a state, price or"
                    + " sources that do not fit");
            return;
        }
        final long sender = authority.principal().identity();
        applying = true;
        engine.referencePrices().begin(timestamp);
        d.sbeRewind();
        for (final ReferencePricesDecoder.PricesDecoder p : d.prices()) {
            engine.referencePrices().entry(sender, p.marketId(), p.sourceId(), p.stateRaw(), p.sources(), p.price(),
                    p.priceTimeUs(), p.ageUs());
        }
        engine.referencePrices().end(correlationId);
    }

    /** The index of the first entry that makes the frame malformed (0 for a frame without entries), or -1. */
    private static int malformedPrice(final ReferencePricesDecoder.PricesDecoder prices) {
        if (prices.count() == 0) {
            return 0;
        }
        int index = 0;
        int before = 0;
        for (final ReferencePricesDecoder.PricesDecoder p : prices) {
            final boolean fits = p.stateRaw() == ReferencePriceState.LIVE.value() ? p.price() != 0 && p.sources() != 0
                    : p.stateRaw() == ReferencePriceState.NONE.value() && p.price() == 0;
            if (!fits || (index > 0 && p.marketId() <= before)) {
                return index;
            }
            before = p.marketId();
            index++;
        }
        return -1;
    }

    /** ReferencePriceConfigSet (82, ADMIN): every value is judged by the engine; nothing here is decode poison. */
    private void handleReferencePriceConfigSet(final long timestamp) {
        final ReferencePriceConfigSetDecoder d = referencePriceConfigSetDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final ReferencePriceConfigSetCommand c = referencePriceConfigSetCommand;
        c.correlationId = d.correlationId();
        c.configVersion = d.configVersion();
        c.marketId = d.marketId();
        c.mode = d.modeRaw();
        c.sourceId = d.sourceId();
        c.maxAgeUs = d.maxAgeUs();
        c.stepBps = d.stepBps();
        c.stepConfirm = d.stepConfirm();
        c.maxSkewUs = d.maxSkewUs();
        c.collarBps = d.collarBps();
        c.required = d.requiredRaw();
        c.haltBps = d.haltBps();
        c.haltTrades = d.haltTrades();
        applying = true;
        engine.referencePrices().applyConfigSet(c, timestamp);
    }

    // ---- amend, quarantine, feed events, queries ----

    private void handleAmendOrder(long timestamp) {
        amendOrderDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final AmendOrderCommand c = amendOrderCommand;
        c.reset();
        c.correlationId = amendOrderDecoder.correlationId();
        c.userId = amendOrderDecoder.userId();
        c.orderId = amendOrderDecoder.orderId();
        c.requestIdHigh = amendOrderDecoder.requestIdHigh();
        c.requestIdLow = amendOrderDecoder.requestIdLow();
        c.newPrice = amendOrderDecoder.newPrice();
        c.newQuantity = amendOrderDecoder.newQuantity();
        // newClientOrderId is a v11 field and the jar floor is 12, so every admitted AmendOrder carries it
        c.newClientOrderIdHigh = amendOrderDecoder.newClientOrderIdHigh();
        c.newClientOrderIdLow = amendOrderDecoder.newClientOrderIdLow();
        applying = true;
        engine.orders().applyAmend(c, timestamp);
    }

    private void handleRequestOrderSnapshot(final SessionAuthority authority) {
        requestOrderSnapshotDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final boolean allUsers = authority.isTrusted() || authority.sessionClass() == SessionClass.ADMIN;
        applying = true;
        engine.orders().applyRequestOrderSnapshot(requestOrderSnapshotDecoder.correlationId(), requestOrderSnapshotDecoder.userId(),
                requestOrderSnapshotDecoder.fromOrderId(), allUsers);
    }

    /**
     * 61. {@code journalSeq} is the cursor key and a range failure is decode poison reported to the engine with the raw
     * journalSeq, meEpoch and tradeId (5.4).
     */
    private void handleMeJournalTrade(long timestamp) {
        meJournalTradeDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int buy = meJournalTradeDecoder.takerIsBuyRaw();
        frameJournalSeq = meJournalTradeDecoder.journalSeq();
        if (!validBool(buy) || (!tradeRanges(meJournalTradeDecoder.tradeId(), meJournalTradeDecoder.price(),
                meJournalTradeDecoder.quantity(), meJournalTradeDecoder.marketId(), meJournalTradeDecoder.takerOrderId(),
                meJournalTradeDecoder.makerOrderId(), meJournalTradeDecoder.takerUserId(), meJournalTradeDecoder.makerUserId(),
                meJournalTradeDecoder.takerOmsOrderId(), meJournalTradeDecoder.makerOmsOrderId()))) {
            rejectDecode("MeJournalTrade takerIsBuy " + buy + " or a range");
            applying = true;
            engine.onFeedPoison(MeJournalTradeDecoder.TEMPLATE_ID,
                    frame.getLong(HEADER + MeJournalTradeDecoder.journalSeqEncodingOffset(), ByteOrder.LITTLE_ENDIAN),
                    frame.getLong(HEADER + MeJournalTradeDecoder.meEpochEncodingOffset(), ByteOrder.LITTLE_ENDIAN),
                    frame.getLong(HEADER + MeJournalTradeDecoder.tradeIdEncodingOffset(), ByteOrder.LITTLE_ENDIAN), timestamp);
            return;
        }
        applying = true;
        engine.onMeTrade(meJournalTradeDecoder.egressSeq(), meJournalTradeDecoder.journalSeq(), meJournalTradeDecoder.tradeId(),
                meJournalTradeDecoder.marketId(), meJournalTradeDecoder.takerOrderId(), meJournalTradeDecoder.takerUserId(),
                meJournalTradeDecoder.makerOrderId(), meJournalTradeDecoder.makerUserId(), meJournalTradeDecoder.price(),
                meJournalTradeDecoder.quantity(), buy == BoolFlag.TRUE.value(), meJournalTradeDecoder.meTimestampUs(),
                meJournalTradeDecoder.takerOmsOrderId(), meJournalTradeDecoder.makerOmsOrderId(), meJournalTradeDecoder.meEpoch(),
                timestamp);
    }

    /**
     * 62, entry by entry in group order, each through D1 with its own raw {@code takerIsBuy} check
     * right before it. DUPLICATE entries are passed over, APPLY entries applied and committed one by one; the first REFUSED
     * entry, or a poisoned one that latched (5.4 rows 1 and 2), stops the batch. A poison that is only counted (a corrupt
     * duplicate or gap entry) is passed over (review 2 NOTE-D). Partial application is exact under the dense cursor.
     */
    private void handleMeJournalTradeBatch(long timestamp) {
        final int groupOffset = HEADER + headerDecoder.blockLength();
        final int blockLength = Short.toUnsignedInt(frame.getShort(groupOffset, ByteOrder.LITTLE_ENDIAN));
        final int groupStart = groupOffset + GROUP_HEADER;
        meJournalTradeBatchDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        int i = 0;
        for (final MeJournalTradeBatchDecoder.TradesDecoder t : meJournalTradeBatchDecoder.trades()) {
            final int at = groupStart + i++ * blockLength;
            final int raw = frame.getByte(at + MeJournalTradeBatchDecoder.TradesDecoder.takerIsBuyEncodingOffset()) & 0xFF;
            final long entrySeq = frame.getLong(at + MeJournalTradeBatchDecoder.TradesDecoder.journalSeqEncodingOffset(),
                    ByteOrder.LITTLE_ENDIAN);
            if (entrySeq > frameJournalSeq) {
                frameJournalSeq = entrySeq;
            }
            if (!validBool(raw) || !tradeRanges(t.tradeId(), t.price(), t.quantity(), t.marketId(), t.takerOrderId(),
                    t.makerOrderId(), t.takerUserId(), t.makerUserId(), t.takerOmsOrderId(), t.makerOmsOrderId())) {
                rejectDecode("MeJournalTradeBatch takerIsBuy " + raw + " or a range at " + (i - 1));
                if (engine.onFeedPoison(MeJournalTradeBatchDecoder.TEMPLATE_ID,
                        frame.getLong(at + MeJournalTradeBatchDecoder.TradesDecoder.journalSeqEncodingOffset(), ByteOrder.LITTLE_ENDIAN),
                        frame.getLong(at + MeJournalTradeBatchDecoder.TradesDecoder.meEpochEncodingOffset(), ByteOrder.LITTLE_ENDIAN),
                        frame.getLong(at + MeJournalTradeBatchDecoder.TradesDecoder.tradeIdEncodingOffset(), ByteOrder.LITTLE_ENDIAN),
                        timestamp)) {
                    return;
                }
                continue;
            }
            if (!engine.onMeTradeEntry(MeJournalTradeBatchDecoder.TEMPLATE_ID, t.egressSeq(), t.journalSeq(), t.tradeId(),
                    t.marketId(), t.takerOrderId(), t.takerUserId(), t.makerOrderId(), t.makerUserId(), t.price(), t.quantity(),
                    raw == BoolFlag.TRUE.value(), t.meTimestampUs(), t.takerOmsOrderId(), t.makerOmsOrderId(), t.meEpoch(), timestamp)) {
                return;
            }
        }
    }

    /**
     * 63. v7 {@code rejectReason} is the ME code verbatim ({@code 0 = NONE}); 255 is never written by the bridge and is
     * decode poison.
     */
    private void handleMeJournalTerminal(long timestamp) {
        meJournalTerminalDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int status = meJournalTerminalDecoder.statusRaw();
        final int meReject = meJournalTerminalDecoder.rejectReason();
        frameJournalSeq = meJournalTerminalDecoder.journalSeq();
        // status 2..4 (5 EXPIRED never comes from the ME); (PJ:74-76): leg, user, market and order ids > 0
        if (status < 2 || status > 4 || meReject < 0 || meReject > 254
                || meJournalTerminalDecoder.orderId() <= 0 || meJournalTerminalDecoder.userId() <= 0
                || meJournalTerminalDecoder.marketId() <= 0 || meJournalTerminalDecoder.omsOrderId() <= 0) {
            rejectDecode("MeJournalTerminal status " + status + " rejectReason " + meReject);
            applying = true;
            engine.onFeedPoison(MeJournalTerminalDecoder.TEMPLATE_ID,
                    frame.getLong(HEADER + MeJournalTerminalDecoder.journalSeqEncodingOffset(), ByteOrder.LITTLE_ENDIAN),
                    frame.getLong(HEADER + MeJournalTerminalDecoder.meEpochEncodingOffset(), ByteOrder.LITTLE_ENDIAN), 0L, timestamp);
            return;
        }
        applying = true;
        engine.onMeTerminal(meJournalTerminalDecoder.egressSeq(), meJournalTerminalDecoder.journalSeq(), meJournalTerminalDecoder.orderId(),
                meJournalTerminalDecoder.userId(), meJournalTerminalDecoder.marketId(), status, meReject,
                meJournalTerminalDecoder.meTimestampUs(), meJournalTerminalDecoder.omsOrderId(), meJournalTerminalDecoder.meEpoch(), timestamp);
    }

    /**
     * 64. Base ranges {@code commandKind 0..2}, {@code result 0..8}, {@code timeInForce 0..2}, then the
     * superset of the projector's rules ({@code PJ:92-101} verbatim, plus core-only (a) {@code ledgerCapacity >= 1}), and
     * every field reaches the engine through the reusable view (zero allocation).
     */
    private void handleMeCommandOutcome(long timestamp) {
        meCommandOutcomeDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int kind = meCommandOutcomeDecoder.commandKind();
        final int result = meCommandOutcomeDecoder.result();
        final int tif = meCommandOutcomeDecoder.timeInForce();
        final int oldCancelled = meCommandOutcomeDecoder.oldCancelled();
        final com.openexchange.core.application.engine.order.MeOutcomeView v = outcomeView.reset();
        v.egressSeq = meCommandOutcomeDecoder.egressSeq();
        v.journalSeq = meCommandOutcomeDecoder.journalSeq();
        v.meEpoch = meCommandOutcomeDecoder.meEpoch();
        v.commandIdHigh = meCommandOutcomeDecoder.commandIdHigh();
        v.commandIdLow = meCommandOutcomeDecoder.commandIdLow();
        v.userId = meCommandOutcomeDecoder.userId();
        v.omsOrderId = meCommandOutcomeDecoder.omsOrderId();
        v.oldOrderId = meCommandOutcomeDecoder.oldOrderId();
        v.price = meCommandOutcomeDecoder.price();
        v.quantity = meCommandOutcomeDecoder.quantity();
        v.budget = meCommandOutcomeDecoder.budget();
        v.marketId = meCommandOutcomeDecoder.marketId();
        v.commandKind = kind;
        v.orderType = meCommandOutcomeDecoder.orderType();
        v.orderSide = meCommandOutcomeDecoder.orderSide();
        v.appliedPosition = meCommandOutcomeDecoder.appliedPosition();
        v.meTimestamp = meCommandOutcomeDecoder.meTimestampUs();
        v.orderId = meCommandOutcomeDecoder.orderId();
        v.status = meCommandOutcomeDecoder.status();
        v.reason = meCommandOutcomeDecoder.reason();
        v.oldCancelled = oldCancelled == 1;
        v.result = result;
        v.timeInForce = tif;
        v.expectedOldRemaining = meCommandOutcomeDecoder.expectedOldRemaining();
        v.ledgerSize = meCommandOutcomeDecoder.ledgerSize();
        v.ledgerCapacity = meCommandOutcomeDecoder.ledgerCapacity();
        v.behaviorVersion = meCommandOutcomeDecoder.behaviorVersion();
        frameJournalSeq = v.journalSeq;
        final boolean base = kind >= 0 && kind <= 2 && result >= 0 && result <= 8 && tif >= 0 && tif <= 2;
        // (oldCancelled 0..1, result >= 2 carries 0) and the superset of the projector's rules
        if (!base || oldCancelled > 1 || (result >= 2 && oldCancelled != 0) || !outcomeRanges(v, oldCancelled)) {
            rejectDecode("MeCommandOutcome kind " + kind + " result " + result + " timeInForce " + tif + " oldCancelled "
                    + oldCancelled + " or a range");
            applying = true;
            engine.onFeedPoison(MeCommandOutcomeDecoder.TEMPLATE_ID, v.journalSeq, v.meEpoch, 0L, timestamp);
            return;
        }
        applying = true;
        engine.onMeOutcome(v, timestamp);
    }

    /** {@code PJ:92-101} verbatim, then core-only (a). */
    private static boolean outcomeRanges(final com.openexchange.core.application.engine.order.MeOutcomeView v,
                                           final int oldCancelledRaw) {
        final int kind = v.commandKind;
        final int result = v.result;
        return !(v.commandIdHigh == 0 && v.commandIdLow == 0)
                && v.userId > 0 && v.omsOrderId > 0 && v.marketId > 0
                && v.appliedPosition >= 0 && v.appliedPosition <= v.egressSeq
                && v.orderId >= 0
                && kind >= 0 && kind <= 2 && v.orderType >= 0 && v.orderType <= 2 && v.orderSide >= 0 && v.orderSide <= 1
                && v.status >= -1 && v.status <= 4 && v.reason >= 0 && oldCancelledRaw <= 1 && result >= 0 && result <= 8
                && (kind == 0 ? v.oldOrderId == 0 : v.oldOrderId > 0)
                && (result <= 1 ? (v.orderId > 0 && v.status >= 0) : (v.orderId == 0 && v.status == -1))
                && (oldCancelledRaw == 0 || kind == 2)
                && v.timeInForce >= 0 && v.timeInForce <= 2
                && v.expectedOldRemaining >= 0 && (kind == 2 || v.expectedOldRemaining == 0)
                && v.ledgerSize >= 0 && v.behaviorVersion >= 1
                && v.ledgerCapacity >= 1; // core-only (a)
    }

    /** For 61 and each 62 entry ({@code PJ:61-63}); takerIsBuy is checked by the caller. */
    private static boolean tradeRanges(final long tradeId, final long price, final long quantity, final int marketId,
                                         final long takerLeg, final long makerLeg, final long takerUser, final long makerUser,
                                         final long takerOms, final long makerOms) {
        return tradeId > 0 && price > 0 && quantity > 0 && marketId > 0 && takerLeg > 0 && makerLeg > 0 && takerUser > 0
                && makerUser > 0 && takerOms > 0 && makerOms > 0;
    }

    private static boolean isFeedTemplate(final int templateId) {
        switch (templateId) {
            case MeJournalTradeDecoder.TEMPLATE_ID:
            case MeJournalTradeBatchDecoder.TEMPLATE_ID:
            case MeJournalTerminalDecoder.TEMPLATE_ID:
            case MeCommandOutcomeDecoder.TEMPLATE_ID:
            case MeCommandReleaseDecoder.TEMPLATE_ID:
            case MeEngineConfigDecoder.TEMPLATE_ID:
            case MeMarketAddedDecoder.TEMPLATE_ID:
                return true;
            default:
                return false;
        }
    }

    /**
     * The node-local BRIDGE lane table. A registered BRIDGE session's highest delivered journalSeq is
     * kept (at most {@link #LANES} lanes, more counted); a lane is dropped once its session is gone or not registered.
     * {@code lanesBehind} = lanes below the cursor, recomputed per feed frame (O(lanes)). Never replicated.
     */
    private void noteLane(final SessionAuthority authority) {
        if (!authority.isTrusted() && authority.sessionClass() == SessionClass.BRIDGE && frameJournalSeq > 0) {
            final long id = authority.sessionId();
            int at = -1;
            for (int i = 0; i < laneCount; i++) {
                if (laneSession[i] == id) {
                    at = i;
                    break;
                }
            }
            if (at < 0) {
                if (laneCount == LANES) {
                    engine.feed().countFeedLaneOverflow();
                } else {
                    at = laneCount++;
                    laneSession[at] = id;
                    laneHighest[at] = 0L;
                }
            }
            if (at >= 0 && frameJournalSeq > laneHighest[at]) {
                laneHighest[at] = frameJournalSeq;
            }
        }
        final long cursor = engine.feed().lastAppliedJournalSeq();
        long behind = 0;
        int w = 0;
        for (int i = 0; i < laneCount; i++) {
            final SessionAuthority a = engine.sessions().get(laneSession[i]);
            if (a == null || !a.isRegistered()) {
                continue; // dropped
            }
            laneSession[w] = laneSession[i];
            laneHighest[w] = laneHighest[i];
            w++;
            if (laneHighest[i] < cursor) {
                behind++;
            }
        }
        laneCount = w;
        engine.feed().setLanesBehind(behind);
    }

    // ---- v8: gateway queries (read-only) and the limits record ----

    private void handleRequestOrderEvents() {
        requestOrderEventsDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.orders().applyRequestOrderEvents(requestOrderEventsDecoder.correlationId(),
                requestOrderEventsDecoder.fromEventSeq(), requestOrderEventsDecoder.maxEvents());
    }

    private void handleRequestUserBalances() {
        requestUserBalancesDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.requestUserBalances(requestUserBalancesDecoder.correlationId(), requestUserBalancesDecoder.userId());
    }

    private void handleRequestCoreConfig() {
        requestCoreConfigDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.requestCoreConfig(requestCoreConfigDecoder.correlationId());
    }

    /** CoreLimitsSet (77, ADMIN): every value is a number the engine judges; nothing here is decode poison. */
    private void handleCoreLimitsSet(final long timestamp) {
        coreLimitsSetDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.applyCoreLimitsSet(coreLimitsSetDecoder.correlationId(), coreLimitsSetDecoder.configVersion(),
                coreLimitsSetDecoder.orderRequestTtlMs(), coreLimitsSetDecoder.moneyRequestTtlMs(),
                coreLimitsSetDecoder.orderEventRingCapacity(), coreLimitsSetDecoder.maxRememberedRequests(),
                coreLimitsSetDecoder.maxUsers(), coreLimitsSetDecoder.maxOpenOrders(), timestamp);
    }

    private void handleRequestPendingDispatch() {
        requestPendingDispatchDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.orders().applyRequestPendingDispatch(requestPendingDispatchDecoder.correlationId(),
                requestPendingDispatchDecoder.fromDispatchSeq(), requestPendingDispatchDecoder.maxEntries());
    }

    /** CoreConfig (70, ADMIN): groups decoded with raw character checks first; the decision table is the engine's. */
    private void handleCoreConfig(long timestamp) {
        coreConfigDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final com.openexchange.core.domain.commands.CoreConfigCommand c = new com.openexchange.core.domain.commands.CoreConfigCommand();
        c.reset();
        c.correlationId = coreConfigDecoder.correlationId();
        c.configVersion = coreConfigDecoder.configVersion();
        c.behaviorVersion = coreConfigDecoder.behaviorVersion();
        // v7: the genesis identity; ADOPT records it and every later CoreConfig must carry the same one
        c.genesisId = coreConfigDecoder.genesisId();
        // v10: the wire ceiling; every accepted header is at least v10, so the field is always present
        c.maxWireVersion = coreConfigDecoder.maxWireVersion();
        final java.util.List<com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef> markets = new java.util.ArrayList<>();
        for (final CoreConfigDecoder.MarketsDecoder m : coreConfigDecoder.markets()) {
            final String symbol = fixedAscii(m::symbol, CoreConfigDecoder.MarketsDecoder.symbolLength());
            if (symbol == null) {
                rejectDecode("CoreConfig market " + m.marketId() + " symbol bytes");
                return;
            }
            markets.add(new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef(m.marketId(), symbol, m.baseAssetId(),
                    m.quoteAssetId(), m.tickSize(), m.minPrice(), m.maxPrice(), m.lotSize()));
        }
        final java.util.List<com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef> assets = new java.util.ArrayList<>();
        for (final CoreConfigDecoder.AssetsDecoder a : coreConfigDecoder.assets()) {
            final String code = fixedAscii(a::code, CoreConfigDecoder.AssetsDecoder.codeLength());
            if (code == null) {
                rejectDecode("CoreConfig asset " + a.assetId() + " code bytes");
                return;
            }
            assets.add(new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef(a.assetId(), code, a.scale()));
        }
        c.markets = markets.toArray(new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef[0]);
        c.assets = assets.toArray(new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef[0]);
        applying = true;
        engine.applyCoreConfig(c, timestamp);
    }

    /** AddMarket (78, ADMIN): symbol and code bytes checked first; the decision table is the engine's. */
    private void handleAddMarket(final long timestamp) {
        final AddMarketDecoder d = addMarketDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final String symbol = fixedAscii(d::symbol, AddMarketDecoder.symbolLength());
        if (symbol == null) {
            rejectDecode("AddMarket market " + d.marketId() + " symbol bytes");
            return;
        }
        final RiskConfigSetCommand risk = new RiskConfigSetCommand();
        risk.configVersion = 1;
        risk.marketId = d.marketId();
        risk.minQuantity = d.minQuantity();
        risk.maxQuantity = d.maxQuantity();
        risk.minNotional = d.minNotional();
        risk.maxNotional = d.maxNotional();
        risk.priceCollarBps = (int) d.priceCollarBps(); // above the int range it turns negative, and the engine refuses it
        risk.maxOrdersPerSec = d.maxOrdersPerSec();
        risk.maxOrdersPerMin = d.maxOrdersPerMin();
        risk.maxOpenOrders = d.maxOpenOrders();
        risk.maxPositionPerMarket = d.maxPositionPerMarket();
        risk.marketBuySlippageBps = (int) d.marketBuySlippageBps();
        final com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef market =
                new com.openexchange.core.domain.commands.CoreConfigCommand.MarketDef(d.marketId(), symbol, d.baseAssetId(),
                        d.quoteAssetId(), d.tickSize(), d.minPrice(), d.maxPrice(), d.lotSize());
        final java.util.List<com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef> assets = new java.util.ArrayList<>();
        for (final AddMarketDecoder.NewAssetsDecoder a : d.newAssets()) {
            if (assets.size() > com.openexchange.core.application.engine.order.CatalogAddition.MAX_NEW_ASSETS) {
                break; // one too many is enough for the engine to refuse it; the group can hold 65,534
            }
            final String code = fixedAscii(a::code, AddMarketDecoder.NewAssetsDecoder.codeLength());
            if (code == null) {
                rejectDecode("AddMarket asset " + a.assetId() + " code bytes");
                return;
            }
            assets.add(new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef(a.assetId(), code, a.scale()));
        }
        final var command = new com.openexchange.core.domain.commands.AddMarketCommand(d.correlationId(), d.genesisId(),
                d.expectedConfigVersion(), market,
                assets.toArray(new com.openexchange.core.domain.commands.CoreConfigCommand.AssetDef[0]), risk,
                d.examplePrice(), d.exampleQuantity());
        applying = true;
        engine.applyAddMarket(command, timestamp);
    }

    private void handleQuarantineOrder(long timestamp) {
        quarantineOrderDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.orders().applyQuarantine(quarantineOrderDecoder.correlationId(), quarantineOrderDecoder.orderId(), timestamp);
    }

    /** Read-only: the engine answers with a FeedPositionReport through the sink. */
    private void handleQueryFeedPosition() {
        queryFeedPositionDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.differingDuplicatesSeen(queryFeedPositionDecoder.differingDuplicatesSeen());
        engine.reportFeedPosition(queryFeedPositionDecoder.correlationId());
    }

    /**
     * Arm/disarm the money journal cluster-wide. A COMMAND, not a query: it is applied on every replica
     * from the log, which is what keeps journalSeq (replicated, snapshotted) identical everywhere.
     */
    private void handleSetMoneyJournal(long timestamp) {
        setMoneyJournalDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int enabled = setMoneyJournalDecoder.enabledRaw();
        if (!validBool(enabled)) {
            rejectDecode("SetMoneyJournal enabled " + enabled);
            return;
        }
        setMoneyJournalCommand.reset();
        setMoneyJournalCommand.setCorrelationId(setMoneyJournalDecoder.correlationId());
        setMoneyJournalCommand.setEnabled(enabled == BoolFlag.TRUE.value());
        applying = true;
        engine.applyCommand(CoreEngine.CMD_SET_MONEY_JOURNAL, setMoneyJournalCommand, timestamp);
    }

    private void handleRequestHaltState() {
        haltStateDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.requestHaltState(haltStateDecoder.correlationId());
    }

    private void handleRequestLedgerPage() {
        ledgerPageDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.requestLedgerPage(ledgerPageDecoder.correlationId(), ledgerPageDecoder.changedSince(),
                ledgerPageDecoder.afterUserId(), ledgerPageDecoder.maxRows());
    }

    /**
     * RegisterSession (replicated): the registry asserts the class against the principal and requires a
     * resumable declaration; the leader-local effects (egress mask, resumable mark, or closing a refused
     * session) go through the transport hooks the service installed.
     */
    private void handleRegisterSession(final SessionAuthority authority, final long timestamp) {
        registerSessionDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int classRaw = registerSessionDecoder.sessionClassRaw();
        final int resumableRaw = registerSessionDecoder.resumableRaw();
        if (classRaw < 0 || classRaw > SessionClass.PROJECTOR.value() || !validBool(resumableRaw)) {
            rejectDecode("RegisterSession class " + classRaw + " resumable " + resumableRaw);
            return;
        }
        final SessionClass asserted = com.openexchange.core.auth.CoreSessionClasses.of(classRaw);
        final EgressChannelsDecoder ch = registerSessionDecoder.channels();
        int mask = 0;
        if (ch.acks())        mask |= CoreEventPublisher.CH_ACKS;
        if (ch.balances())    mask |= CoreEventPublisher.CH_BALANCES;
        if (ch.settlements()) mask |= CoreEventPublisher.CH_SETTLEMENTS;
        if (ch.snapshots())   mask |= CoreEventPublisher.CH_SNAPSHOTS;
        if (ch.orders())      mask |= CoreEventPublisher.CH_ORDERS;
        if (ch.dispatch())    mask |= CoreEventPublisher.CH_DISPATCH;
        if (ch.control())     mask |= CoreEventPublisher.CH_CONTROL;
        final long correlationId = registerSessionDecoder.correlationId();
        final int readerKind = registerSessionDecoder.readerKind();
        final long identity = registerSessionDecoder.identity();
        final long sourceEpoch = registerSessionDecoder.sourceEpoch();
        applying = true;
        final var registration = engine.applyRegisterSession(authority.sessionId(), correlationId, asserted, mask,
                resumableRaw == BoolFlag.TRUE.value(), readerKind, identity, sourceEpoch, timestamp);
        if (registration.result() == com.openexchange.core.domain.AdminResult.REJECTED) {
            hooks.onSessionRejected(authority.sessionId());
        } else {
            hooks.onSessionRegistered(authority.sessionId(), mask, true);
        }
    }

    /** OrderEntryGate (ADMIN, replicated): raw enum bytes are validated before anything is applied. */
    private void handleOrderEntryGate(final long timestamp) {
        orderEntryGateDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final GateState state = GateState.fromCode(orderEntryGateDecoder.stateRaw());
        final GateReason reason = GateReason.fromCode(orderEntryGateDecoder.reasonRaw());
        if (state == null || reason == null) {
            rejectDecode("OrderEntryGate state " + orderEntryGateDecoder.stateRaw() + " reason " + orderEntryGateDecoder.reasonRaw());
            return;
        }
        applying = true;
        engine.applyOrderEntryGate(orderEntryGateDecoder.correlationId(), orderEntryGateDecoder.marketId(), state, reason, timestamp);
    }

    // ---- v7: the feed control templates ----

    /** FeedHalt (66, BRIDGE): {@code reason 1..5}; NONE (0) is not a halt. */
    private void handleFeedHalt(final SessionAuthority authority, final long timestamp) {
        feedHaltDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int reason = feedHaltDecoder.reasonRaw();
        if (reason < 1 || reason > 5) {
            rejectDecode("FeedHalt reason " + reason);
            return;
        }
        applying = true;
        engine.applyFeedHalt(authority.sessionId(), feedHaltDecoder.correlationId(),
                com.openexchange.core.domain.FeedHaltReason.fromCode(reason), feedHaltDecoder.meEpochSeen(),
                feedHaltDecoder.expectedJournalSeq(), feedHaltDecoder.seenJournalSeq(), feedHaltDecoder.bridgeIdentity(), timestamp);
    }

    /**
     * MeCommandRelease (67, BRIDGE): every entry's {@code scope 0..1} and {@code result 0..2}, located by the frame's own
     * dimensions as for 62, and the ranges ({@code PJ:118-125} and core-only (c)), then the content goes to
     * the engine through the reusable view.
     */
    private void handleMeCommandRelease(final long timestamp) {
        final int groupOffset = HEADER + headerDecoder.blockLength();
        final int entryBlock = Short.toUnsignedInt(frame.getShort(groupOffset, ByteOrder.LITTLE_ENDIAN));
        final int count = Short.toUnsignedInt(frame.getShort(groupOffset + 2, ByteOrder.LITTLE_ENDIAN));
        final int groupStart = groupOffset + GROUP_HEADER;
        final long journalSeq = frame.getLong(HEADER + MeCommandReleaseDecoder.journalSeqEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        final long meEpoch = frame.getLong(HEADER + MeCommandReleaseDecoder.meEpochEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        frameJournalSeq = journalSeq;
        final com.openexchange.core.application.engine.order.MeReleaseView v = releaseView.reset();
        v.egressSeq = frame.getLong(HEADER + MeCommandReleaseDecoder.egressSeqEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        v.journalSeq = journalSeq;
        v.meEpoch = meEpoch;
        v.releaseSeq = frame.getLong(HEADER + MeCommandReleaseDecoder.releaseSeqEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        v.ledgerSize = frame.getInt(HEADER + MeCommandReleaseDecoder.ledgerSizeEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        v.ledgerCapacity = frame.getInt(HEADER + MeCommandReleaseDecoder.ledgerCapacityEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        v.tombstoneRanges = frame.getInt(HEADER + MeCommandReleaseDecoder.tombstoneRangesEncodingOffset(), ByteOrder.LITTLE_ENDIAN);
        boolean poison = (v.releaseSeq < 0 || v.ledgerSize < 0 || v.ledgerCapacity < 1 || v.tombstoneRanges < 0);
        for (int i = 0; i < count; i++) {
            final int at = groupStart + i * entryBlock;
            final int scope = frame.getByte(at + MeCommandReleaseDecoder.ReleasesDecoder.scopeEncodingOffset()) & 0xFF;
            final int result = frame.getByte(at + MeCommandReleaseDecoder.ReleasesDecoder.resultEncodingOffset()) & 0xFF;
            final long high = frame.getLong(at + MeCommandReleaseDecoder.ReleasesDecoder.commandIdHighEncodingOffset(),
                    ByteOrder.LITTLE_ENDIAN);
            final long floor = frame.getLong(at + MeCommandReleaseDecoder.ReleasesDecoder.idLowFloorEncodingOffset(),
                    ByteOrder.LITTLE_ENDIAN);
            final int removed = frame.getInt(at + MeCommandReleaseDecoder.ReleasesDecoder.removedEncodingOffset(),
                    ByteOrder.LITTLE_ENDIAN);
            if (scope > 1 || result > 2 || removed < 0 || high < 1 || floor < 0 || (result == 2 && scope != 1)) {
                poison = true;
            }
            if (!poison) {
                v.add(high, floor, scope, result, removed);
            }
            if (poison) {
                rejectDecode("MeCommandRelease entry " + i + ": scope " + scope + " result " + result + " or a range");
                break;
            }
        }
        if (poison) {
            if (count == 0) {
                rejectDecode("MeCommandRelease root: a range");
            }
            applying = true;
            engine.onFeedPoison(MeCommandReleaseDecoder.TEMPLATE_ID, journalSeq, meEpoch, 0L, timestamp);
            return;
        }
        applying = true;
        engine.onMeRelease(v, timestamp); // The content is served
    }

    /** MeEngineConfig (68, BRIDGE): {@code decision 0..3}. */
    private void handleMeEngineConfig(final long timestamp) {
        meEngineConfigDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int decision = meEngineConfigDecoder.decisionRaw();
        if (decision > 3) {
            rejectDecode("MeEngineConfig decision " + decision);
            applying = true;
            engine.onFeedPoison(MeEngineConfigDecoder.TEMPLATE_ID, meEngineConfigDecoder.journalSeq(),
                    meEngineConfigDecoder.meEpoch(), 0L, timestamp);
            return;
        }
        frameJournalSeq = meEngineConfigDecoder.journalSeq();
        applying = true;
        engine.onMeEngineConfig(meEngineConfigDecoder.egressSeq(), meEngineConfigDecoder.journalSeq(), meEngineConfigDecoder.meEpoch(),
                meEngineConfigDecoder.configVersion(), meEngineConfigDecoder.behaviorVersion(), meEngineConfigDecoder.ledgerCapacity(),
                meEngineConfigDecoder.maxWireVersion(), com.openexchange.core.domain.ConfigDecision.fromCode(decision), timestamp,
                hooks::onSessionRejected);
    }

    /** MeMarketAdded (69, BRIDGE): a symbol that is no printable ASCII is poison; every number is the engine's to judge. */
    private void handleMeMarketAdded(final long timestamp) {
        meMarketAddedDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final String symbol = fixedAscii(meMarketAddedDecoder::symbol, MeMarketAddedDecoder.symbolLength());
        frameJournalSeq = meMarketAddedDecoder.journalSeq();
        if (symbol == null) {
            rejectDecode("MeMarketAdded market " + meMarketAddedDecoder.marketId() + " symbol bytes");
            applying = true;
            engine.onFeedPoison(MeMarketAddedDecoder.TEMPLATE_ID, meMarketAddedDecoder.journalSeq(),
                    meMarketAddedDecoder.meEpoch(), 0L, timestamp);
            return;
        }
        applying = true;
        engine.onMeMarketAdded(meMarketAddedDecoder.egressSeq(), meMarketAddedDecoder.journalSeq(),
                meMarketAddedDecoder.meEpoch(), meMarketAddedDecoder.configVersion(), meMarketAddedDecoder.marketId(), symbol,
                meMarketAddedDecoder.minPrice(), meMarketAddedDecoder.maxPrice(), meMarketAddedDecoder.tickSize(), timestamp);
    }

    /** FeedLatchClear (76, ADMIN): {@code haltReason 1..6}; the engine refuses 6 by name, no command leaves that halt. */
    private void handleFeedLatchClear(final long timestamp) {
        feedLatchClearDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int reason = feedLatchClearDecoder.haltReasonRaw();
        if (reason < 1 || reason > 6) {
            rejectDecode("FeedLatchClear haltReason " + reason);
            return;
        }
        applying = true;
        engine.applyFeedLatchClear(feedLatchClearDecoder.correlationId(), com.openexchange.core.domain.FeedHaltReason.fromCode(reason),
                feedLatchClearDecoder.journalSeq(), timestamp);
    }

    /** ExchangeHold (87, ADMIN). An id with bytes no id can have reaches the engine empty and is answered INVALID. */
    private void handleExchangeHold(final long timestamp) {
        exchangeHoldDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int action = exchangeHoldDecoder.actionRaw();
        if (action != ExchangeHoldAction.HOLD.value() && action != ExchangeHoldAction.LIFT.value()) {
            rejectDecode("ExchangeHold action " + action);
            return;
        }
        final String restoreId = exchangeId(exchangeHoldDecoder::restoreId);
        applying = true;
        engine.applyExchangeHold(exchangeHoldDecoder.correlationId(), action == ExchangeHoldAction.LIFT.value(), restoreId,
                timestamp);
    }

    /** SetAccountLock (79, ADMIN). The engine judges the raw flags and the reason, so a wrong one gets an answer. */
    private void handleSetAccountLock(final long timestamp) {
        setAccountLockDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final SetAccountLockDecoder d = setAccountLockDecoder;
        applying = true;
        engine.applySetAccountLock(d.correlationId(), d.requestIdHigh(), d.requestIdLow(), d.userId(), d.expectedLockVersion(),
                d.blockWithdrawalsRaw(), d.blockNewOrdersRaw(), d.reasonRaw(), timestamp);
    }

    /** AdminCancelOrder (90, ADMIN). */
    private void handleAdminCancelOrder(final long timestamp) {
        adminCancelOrderDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final CancelOrderCommand c = cancelOrderCommand;
        c.reset();
        c.correlationId = adminCancelOrderDecoder.correlationId();
        c.userId = adminCancelOrderDecoder.userId();
        c.orderId = adminCancelOrderDecoder.orderId();
        c.requestIdHigh = adminCancelOrderDecoder.requestIdHigh();
        c.requestIdLow = adminCancelOrderDecoder.requestIdLow();
        applying = true;
        final CoreRejectReason answer = engine.orders().applyAdminCancel(c, timestamp);
        System.out.println("ADMIN CANCEL: correlationId=" + c.correlationId + " requestId=" + c.requestIdHigh + "/" + c.requestIdLow
                + " user=" + c.userId + " order=" + c.orderId + " answer=" + (answer == CoreRejectReason.NONE ? "PENDING_CANCEL" : answer));
    }

    /** ExchangeSeal (88, ADMIN). */
    private void handleExchangeSeal(final long timestamp) {
        exchangeSealDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final String restoreId = exchangeId(exchangeSealDecoder::restoreId);
        final String successorBranch = exchangeId(exchangeSealDecoder::successorBranch);
        final int acceptedMissing = frame.getInt(HEADER + ExchangeSealDecoder.acceptedMissingEncodingOffset(),
                ByteOrder.LITTLE_ENDIAN);
        applying = true;
        engine.applyExchangeSeal(exchangeSealDecoder.correlationId(), restoreId, successorBranch,
                exchangeSealDecoder.expectedMoneySeq(), acceptedMissing, timestamp);
    }

    /** The id, or empty when a byte is not printable or follows the end: an empty id fits nothing. */
    private static String exchangeId(final java.util.function.IntUnaryOperator byteAt) {
        final String id = fixedAscii(byteAt, com.openexchange.core.application.engine.hold.ExchangeHold.ID_BYTES);
        if (id == null) {
            return "";
        }
        for (int i = id.length(); i < com.openexchange.core.application.engine.hold.ExchangeHold.ID_BYTES; i++) {
            if (byteAt.applyAsInt(i) != 0) {
                return "";
            }
        }
        return id;
    }

    private void handleRequestExchangeHold() {
        requestExchangeHoldDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        applying = true;
        engine.requestExchangeHold(requestExchangeHoldDecoder.correlationId());
    }

    /** StartCheckReport (83): at most {@link #CHECKS_GROUP_CAP} entries (the frame gate); the engine judges their number. */
    private void handleStartCheckReport(final long timestamp) {
        startCheckReportDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int part = startCheckReportDecoder.partRaw();
        if (part > StartCheckPart.MONEY.value()) {
            rejectDecode("StartCheckReport part " + part);
            return;
        }
        applying = true;
        int n = 0;
        for (final StartCheckReportDecoder.ChecksDecoder check : startCheckReportDecoder.checks()) {
            engine.startCheckEntry(n++, check.term(), check.checkTimeUs(), check.value());
        }
        engine.applyStartCheckReport(part == StartCheckPart.MATCH.value(), n, timestamp);
    }

    /** StartCheckPass (84, ADMIN). */
    private void handleStartCheckPass(final long timestamp) {
        startCheckPassDecoder.wrapAndApplyHeader(frame, 0, headerDecoder);
        final int part = startCheckPassDecoder.partRaw();
        if (part > StartCheckPart.OPERATOR.value()) {
            rejectDecode("StartCheckPass part " + part);
            return;
        }
        applying = true;
        engine.applyStartCheckPass(startCheckPassDecoder.correlationId(), startCheckPassDecoder.term(),
                startCheckPassDecoder.checkTimeUs(), 1 << part, startCheckPassDecoder.neverReadHead(),
                timestamp);
    }

    /**
     * The templates served before the genesis CoreConfig is recorded: the CoreConfig itself, RegisterSession,
     * the read-only queries and SetMoneyJournal. Nothing else runs without a recorded behaviour.
     */
    static boolean servedBeforeConfig(final int templateId) {
        return templateId == CoreConfigDecoder.TEMPLATE_ID || templateId == RegisterSessionDecoder.TEMPLATE_ID
                || templateId == SetMoneyJournalDecoder.TEMPLATE_ID
                || isQuery(templateId);
    }

    /**
     * Step 5b: a command that needs a recorded CoreConfig arrived before one. A feed frame (the ME journal entries,
     * FeedHalt and the FORWARDER's MarketTick) is counted and dropped (no reply: the source resends from its cursor
     * once the feed binds, and a later tick supersedes a dropped one); every other command gets the ORIGIN
     * {@code OrderReject{GATE_CLOSED}} with detail 0 naming the template. Nothing is applied.
     */
    private void refuseUnconfigured(final int templateId) {
        final long n = ++unconfiguredRefusedCount;
        if (shouldLogReject(n)) {
            System.err.println("INGRESS REFUSED (no CoreConfig recorded): templateId=" + templateId
                    + "; unconfiguredRefusals=" + n);
        }
        if (isFeedTemplate(templateId) || templateId == FeedHaltDecoder.TEMPLATE_ID
                || templateId == MarketTickDecoder.TEMPLATE_ID) {
            return; // a FORWARDER tick is a feed frame too: the next tick supersedes it, so no reply per tick
        }
        engine.rejectUnauthorised(templateId, correlationIdOf(templateId), userIdOf(templateId),
                CoreRejectReason.GATE_CLOSED, 0L);
    }

    /** The frame's correlationId when its template starts with one, else 0. Frame already bounds-checked. */
    private long correlationIdOf(final int templateId) {
        return HAS_CORRELATION[templateId] ? frame.getLong(HEADER) : 0L;
    }

    /** The frame's userId for a user-scoped template, else 0. Offsets come from the generated codecs. */
    private long userIdOf(final int templateId) {
        switch (templateId) {
            case DepositDecoder.TEMPLATE_ID:  return frame.getLong(HEADER + DepositDecoder.userIdEncodingOffset());
            case WithdrawDecoder.TEMPLATE_ID: return frame.getLong(HEADER + WithdrawDecoder.userIdEncodingOffset());
            case CreateOrderDecoder.TEMPLATE_ID: return frame.getLong(HEADER + CreateOrderDecoder.userIdEncodingOffset());
            case CancelOrderDecoder.TEMPLATE_ID: return frame.getLong(HEADER + CancelOrderDecoder.userIdEncodingOffset());
            case AmendOrderDecoder.TEMPLATE_ID:  return frame.getLong(HEADER + AmendOrderDecoder.userIdEncodingOffset());
            case RequestOrderSnapshotDecoder.TEMPLATE_ID: return frame.getLong(HEADER + RequestOrderSnapshotDecoder.userIdEncodingOffset());
            case RequestUserBalancesDecoder.TEMPLATE_ID: return frame.getLong(HEADER + RequestUserBalancesDecoder.userIdEncodingOffset());
            case AdminCancelOrderDecoder.TEMPLATE_ID: return frame.getLong(HEADER + AdminCancelOrderDecoder.userIdEncodingOffset());
            case SetAccountLockDecoder.TEMPLATE_ID: return frame.getLong(HEADER + SetAccountLockDecoder.userIdEncodingOffset());
            default: return 0L;
        }
    }

    // ---- validity helpers (no allocation, no throw) ----

    private boolean validAsset(final int assetId) {
        return engine.coreConfig().validAsset(assetId);
    }

    /** A money boolean is 0 or 1. 255 (NULL_VAL) is not a value for money either. */
    private static boolean validBool(final int raw) {
        return raw == BoolFlag.FALSE.value() || raw == BoolFlag.TRUE.value();
    }

    /** Schema-declared cap of MeJournalTradeBatch (62) entries per frame. */
    static final int TRADE_BATCH_GROUP_CAP = 64;
    /** Frozen v7 cap of MeCommandRelease (67) entries per frame (keeps the journal frame unfragmented). */
    static final int RELEASE_GROUP_CAP = 48;
    /** Schema-declared caps of ReferencePrices (81) and StartCheckReport (83) entries per frame. */
    static final int PRICES_GROUP_CAP = 64;
    static final int CHECKS_GROUP_CAP = 8;

    /**
     * Where a frame of {@code templateId} whose root ends at {@code rootEnd} ends: {@code rootEnd} for a template
     * without groups; after its groups for a grouped one (MeJournalTradeBatch's trades with at most
     * {@link #TRADE_BATCH_GROUP_CAP} entries, CoreConfig's markets then assets, MeCommandRelease's releases with at
     * most {@link #RELEASE_GROUP_CAP} entries, ReferencePrices' prices and StartCheckReport's checks at their caps, AddMarket's new assets), each entry of exactly its length at the header's version. -1 when a
     * group header is missing, an entry length differs, the count exceeds its cap, or the entries run past the frame.
     * No ingress template carries variable-length data.
     */
    private int frameEnd(final int templateId, final int version, final int rootEnd, final int length) {
        switch (templateId) {
            case MeJournalTradeBatchDecoder.TEMPLATE_ID:
                return groupEnd(rootEnd, entryLengths.entryLength(templateId, TRADES_GROUP, version), length,
                        TRADE_BATCH_GROUP_CAP);
            case CoreConfigDecoder.TEMPLATE_ID: {
                final int marketsEnd = groupEnd(rootEnd, entryLengths.entryLength(templateId, MARKETS_GROUP, version),
                        length, Integer.MAX_VALUE);
                return marketsEnd < 0 ? -1 : groupEnd(marketsEnd,
                        entryLengths.entryLength(templateId, ASSETS_GROUP, version), length, Integer.MAX_VALUE);
            }
            case MeCommandReleaseDecoder.TEMPLATE_ID:
                return groupEnd(rootEnd, entryLengths.entryLength(templateId, RELEASES_GROUP, version), length,
                        RELEASE_GROUP_CAP);
            case ReferencePricesDecoder.TEMPLATE_ID:
                return groupEnd(rootEnd, entryLengths.entryLength(templateId, PRICES_GROUP, version), length,
                        PRICES_GROUP_CAP);
            case StartCheckReportDecoder.TEMPLATE_ID:
                return groupEnd(rootEnd, entryLengths.entryLength(templateId, CHECKS_GROUP, version), length,
                        CHECKS_GROUP_CAP);
            case AddMarketDecoder.TEMPLATE_ID: // the engine refuses a third new asset by name
                return groupEnd(rootEnd, entryLengths.entryLength(templateId, NEW_ASSETS_GROUP, version), length,
                        Integer.MAX_VALUE);
            default:
                return rootEnd;
        }
    }

    /** A fixed-length SBE char field as a String up to the first NUL; null when a byte is not printable ASCII. */
    private static String fixedAscii(final java.util.function.IntUnaryOperator byteAt, final int length) {
        final StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            final int b = byteAt.applyAsInt(i) & 0xFF;
            if (b == 0) {
                break;
            }
            if (b < 0x21 || b > 0x7E) {
                return null;
            }
            sb.append((char) b);
        }
        return sb.toString();
    }

    /**
     * The end of one repeating group starting at {@code groupOffset}: its header present, the entry block exactly the
     * entry of the header's version ({@code entryBlock}, from {@link MoneySchemaLayout#entryLength}), at most
     * {@code maxCount} entries, all inside the frame. -1 otherwise.
     */
    private int groupEnd(final int groupOffset, final int entryBlock, final int length, final int maxCount) {
        if (groupOffset < 0 || length - groupOffset < GROUP_HEADER || entryBlock <= 0) {
            return -1;
        }
        final int groupBlock = Short.toUnsignedInt(frame.getShort(groupOffset, ByteOrder.LITTLE_ENDIAN));
        final int count = Short.toUnsignedInt(frame.getShort(groupOffset + 2, ByteOrder.LITTLE_ENDIAN));
        if (groupBlock != entryBlock || count > maxCount
                || (long) groupBlock * count > length - groupOffset - GROUP_HEADER) {
            return -1;
        }
        return groupOffset + GROUP_HEADER + groupBlock * count;
    }

    /**
     * A known template in range whose frame is not exactly its version's layout (root, group entries, total length):
     * counted with the decode rejects and in its own counter, logged (sampled), answered like every refused frame.
     */
    private void refuseShape(final SessionAuthority authority, final int templateId, final String what,
                             final long detail) {
        ++decodeRejectCount;
        final long n = ++frameShapeRejectCount;
        if (shouldLogReject(n)) {
            System.err.println("INGRESS REFUSED (frame shape): templateId=" + templateId + " " + what + " session="
                    + authority.sessionId() + "; frameShapeRejects=" + n);
        }
        replyRefused(authority, templateId, detail);
    }

    /**
     * The ORIGIN {@code OrderReject{INVALID}} for a frame refused before any decode, naming its template, with the
     * frame's correlationId when its template starts with one and the frame holds it (else 0) and {@code detail} the
     * refused value (the header version, the declared block, the frame length). Only to a session of class GATEWAY,
     * ADMIN, TOOL or TREASURY; every other class (a FORWARDER or BRIDGE feed, a REPLICA) and a session without a
     * principal get none. A frame shorter than the message header gets no reply at all: it never reaches this method,
     * because it holds no template to name ({@link #rejectFrameBounds} only counts it). Egress only: no replicated
     * state changes.
     */
    private void replyRefused(final SessionAuthority authority, final int templateId, final long detail) {
        final SessionClass c = authority.sessionClass();
        if (c != SessionClass.GATEWAY && c != SessionClass.ADMIN && c != SessionClass.TOOL
                && c != SessionClass.TREASURY) {
            return;
        }
        final long correlationId = templateId >= 0 && templateId < HAS_CORRELATION.length
                && HAS_CORRELATION[templateId] && frame.capacity() >= HEADER + 8 ? frame.getLong(HEADER) : 0L;
        refusalRepliesCount++;
        engine.rejectFrame(templateId, correlationId, detail);
    }

    private static boolean shouldLogReject(final long tally) {
        return com.openexchange.core.infrastructure.Logger.sampled(tally); // the first of each kind, then one in 1000
    }

    private void rejectFrameBounds() {
        final long n = ++decodeRejectCount;
        if (shouldLogReject(n)) {
            System.err.println("INGRESS DROP (frame bounds); decodeRejects=" + n);
        }
    }

    private void rejectDecode(final String what) {
        final long n = ++decodeRejectCount;
        if (shouldLogReject(n)) {
            System.err.println("INGRESS DROP (decode): templateId=" + headerDecoder.templateId()
                    + " " + what + "; decodeRejects=" + n);
        }
    }

    /** A FORWARDER answers for the part MATCH, a PROJECTOR for MONEY; any other part value is nobody's. */
    private boolean partAllowed(final SessionClass sessionClass) {
        final int part = startCheckReportDecoder.wrapAndApplyHeader(frame, 0, headerDecoder).partRaw();
        return part == (sessionClass == SessionClass.FORWARDER ? StartCheckPart.MATCH : StartCheckPart.MONEY).value();
    }

    /** Nothing is applied; the sender's class decides whether it is answered ({@link #replyRefused}). */
    private void unhandled(final SessionAuthority authority, final int templateId) {
        final long n = ++unhandledTemplateCount;
        if (shouldLogReject(n)) {
            System.err.println("INGRESS DROP (unhandled template): templateId=" + templateId + " is in money-schema v"
                    + EXPECTED_SCHEMA_VERSION + " but not served by this build; unhandledTemplates=" + n);
        }
        replyRefused(authority, templateId, 0L);
    }

    // ---- scrapeable counters ----

    /** Frames dropped for a schemaId mismatch or a version outside the supported set, before any body decode. */
    public long schemaRejectCount() { return schemaRejectCount; }

    /** Frames dropped because their header version is above the recorded wire ceiling (node-local, never replicated). */
    public long aboveCeilingDropCount() { return aboveCeilingDropCount; }

    /** Frames dropped for frame/group bounds or an invalid enum/field byte. Expected under poison input. */
    public long decodeRejectCount() { return decodeRejectCount; }

    /** Apply faults. A nonzero count fences dispatch until process restart. */
    public long applyErrorCount() { return applyErrorCount; }

    /** Frames whose templateId this schema does not define. */
    public long unknownTemplateCount() { return unknownTemplateCount; }

    /** Known templates in range refused for their shape: root, group entry or total length not exactly the layout. */
    public long frameShapeRejectCount() { return frameShapeRejectCount; }

    /** ORIGIN {@code OrderReject{INVALID}} replies sent for refused frames. */
    public long refusalRepliesCount() { return refusalRepliesCount; }

    /** Frames whose templateId is in the schema but not served by this build. */
    public long unhandledTemplateCount() { return unhandledTemplateCount; }

    /** Money and order commands refused because no CoreConfig is recorded yet (step 5b). */
    public long unconfiguredRefusedCount() { return unconfiguredRefusedCount; }
}
