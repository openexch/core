// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.domain.ConfigDecision;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.ReleaseResult;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.infrastructure.generated.AdmissionStateDecoder;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CoreConfigDecoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.FeedHaltDecoder;
import com.openexchange.core.infrastructure.generated.FeedLatchClearDecoder;
import com.openexchange.core.infrastructure.generated.FeedPositionReportDecoder;
import com.openexchange.core.infrastructure.generated.GateReasonsDecoder;
import com.openexchange.core.infrastructure.generated.MeCommandOutcomeDecoder;
import com.openexchange.core.infrastructure.generated.MeCommandReleaseDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchBatchDecoder;
import com.openexchange.core.infrastructure.generated.MeDispatchDecoder;
import com.openexchange.core.infrastructure.generated.MeEngineConfigDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTerminalDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeDecoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderEventBatchDecoder;
import com.openexchange.core.infrastructure.generated.OrderEventDecoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxer;
import com.openexchange.core.infrastructure.persistence.CoreSbeDemuxerAccess;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.ByteOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Every block length, offset and enum value the money schema freezes, checked against the generated codecs. Version 8
 * added templates and one enum value and moved nothing: the v7 additions still sit after the unchanged v6 prefix of each
 * template, the v8 templates are new ids, the domain enums carry the wire codes. Version 9 appends one field, genesisId,
 * to the replies 116 and 118 after their v8 root block and moves nothing else. Version 10 appends one field,
 * maxWireVersion, to CoreConfig 70 (after genesisId, root block 24 to 26) and to the reply 118 (after genesisId, root
 * block 57 to 59), and moves nothing else. Version 11 appends fill economics and a new clientOrderId on amend:
 * AmendOrder 52 (root 56 to 72), OrderAck 100 (74 to 98), OrderEvent 102 and the entries of 103 and 115 (167 to 192),
 * the OrderSnapshotBatch 106 entry (160 to 168) and its root (0 to 8), one enum (Liquidity) and one OrderFaultKind
 * value, and moves nothing else. Version 12 removes the manual Hold 3 and Release 4 with their replies 10, 11 and 23,
 * and the legacy settle templates 5, 6, 30 and 33; every remaining template keeps its id, blocks and offsets. There is no
 * version 13. Version 14 adds haltedBy to AdmissionState 109 and to the market entry of 118, the templates 81 to 84 and
 * the session classes PRICE and PROJECTOR. Version 15 adds the templates 69, 78, 79, 85, 86, 90 and
 * 121 to 123, appends neverReadHead to StartCheckPass 84 (root 25 to 33), and removes the unpaged snapshots 8, 9, 18, 19, 20
 * and 25, the settlement confirmations 13 and 24, Subscribe 31 and RequestRiskConfig 75. It also replaces one time and a cap
 * (int64, int32) by two times and three bounds for the whole engine (int64, int64, 3 x int32) in CoreLimitsSet 77 (root 28 to
 * 44) and in the reply 118, whose later root fields move by 16 (root 59 to 75), and
 * appends the lock of the account to UserBalances 117 (root 25 to 32). A frame below version 15 is refused by the jar
 * range (schema reject, counted).
 */
public class MoneySchemaV15LayoutTest {

    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;

    @Test
    public void schemaIdentity() {
        assertEquals(2, MessageHeaderDecoder.SCHEMA_ID);
        assertEquals(15, MessageHeaderDecoder.SCHEMA_VERSION);
        assertEquals("0.15", MessageHeaderDecoder.SEMANTIC_VERSION);
    }

    /** Version 8: the gateway queries 54 to 56, the limits record 77 and the replies 115 to 118. */
    @Test
    public void gatewayQueryTemplates() {
        final String g = "com.openexchange.core.infrastructure.generated.";
        // {decoder, templateId, root block length}
        final Object[][] roots = {
            {"RequestOrderEventsDecoder", 54, 20}, {"RequestUserBalancesDecoder", 55, 16}, {"RequestCoreConfigDecoder", 56, 8},
            {"CoreLimitsSetDecoder", 77, 44}, {"OrderEventsPageDecoder", 115, 8}, {"OrderEventsEndDecoder", 116, 44},
            {"UserBalancesDecoder", 117, 32}, {"SetAccountLockDecoder", 79, 39}, {"AdminCancelOrderDecoder", 90, 40}, {"CoreConfigReportDecoder", 118, 75},
        };
        for (final Object[] row : roots) {
            try {
                final Class<?> c = Class.forName(g + row[0]);
                assertEquals(row[0] + " templateId", row[1], c.getField("TEMPLATE_ID").get(null));
                assertEquals(row[0] + " block length", row[2], c.getField("BLOCK_LENGTH").get(null));
                assertEquals(row[0] + " is generated from the v15 schema", 15, c.getField("SCHEMA_VERSION").get(null));
                // the ingress templates are in the demuxer's table; the replies are egress and are not
                assertEquals(row[0] + " in the ingress table", (Integer) row[1] < 100 ? row[2] : (Object) (-1),
                        CoreSbeDemuxerAccess.blockLength((Integer) row[1]));
            } catch (final ReflectiveOperationException e) {
                throw new AssertionError(row[0] + ": " + e);
            }
        }
        // 54
        assertEquals(0, com.openexchange.core.infrastructure.generated.RequestOrderEventsDecoder.correlationIdEncodingOffset());
        assertEquals(8, com.openexchange.core.infrastructure.generated.RequestOrderEventsDecoder.fromEventSeqEncodingOffset());
        assertEquals(16, com.openexchange.core.infrastructure.generated.RequestOrderEventsDecoder.maxEventsEncodingOffset());
        // 55
        assertEquals(8, com.openexchange.core.infrastructure.generated.RequestUserBalancesDecoder.userIdEncodingOffset());
        // 77
        assertEquals(8, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.configVersionEncodingOffset());
        assertEquals(12, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.orderRequestTtlMsEncodingOffset());
        assertEquals(20, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.moneyRequestTtlMsEncodingOffset());
        assertEquals(28, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.orderEventRingCapacityEncodingOffset());
        assertEquals(32, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.maxRememberedRequestsEncodingOffset());
        assertEquals(36, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.maxUsersEncodingOffset());
        assertEquals(40, com.openexchange.core.infrastructure.generated.CoreLimitsSetDecoder.maxOpenOrdersEncodingOffset());
        // 115: an entry is the OrderEvent block, field for field
        assertEquals(OrderEventDecoder.BLOCK_LENGTH,
                com.openexchange.core.infrastructure.generated.OrderEventsPageDecoder.EventsDecoder.sbeBlockLength());
        assertEquals(192, OrderEventDecoder.BLOCK_LENGTH);
        assertEquals(OrderEventBatchDecoder.EventsDecoder.sbeBlockLength(),
                com.openexchange.core.infrastructure.generated.OrderEventsPageDecoder.EventsDecoder.sbeBlockLength());
        final String[] eventFields = {"eventSeq", "logPosition", "orderId", "userId", "marketId", "eventKind", "status", "reason",
            "side", "orderType", "timeInForce", "price", "stopPrice", "quantity", "filledQty", "remainingQty", "lastPrice",
            "lastQty", "tradeId", "meOrderId", "holdAssetId", "holdAmount", "holdRemaining", "clientOrderIdHigh",
            "clientOrderIdLow", "createdAtUs", "updatedAtUs", "meReason", "liquidity", "cumQuoteQty",
            "replaceClientOrderIdHigh", "replaceClientOrderIdLow"};
        for (final String f : eventFields) {
            try {
                assertEquals("115 entry field " + f + " sits where 102 has it",
                        OrderEventDecoder.class.getMethod(f + "EncodingOffset").invoke(null),
                        com.openexchange.core.infrastructure.generated.OrderEventsPageDecoder.EventsDecoder.class
                                .getMethod(f + "EncodingOffset").invoke(null));
            } catch (final ReflectiveOperationException e) {
                throw new AssertionError(f + ": " + e);
            }
        }
        assertEquals("115 at 42 entries fits one fragment at the 8192 MTU", 8084, HEADER + 8 + 4 + 42 * 192);
        // 116
        assertEquals(8, com.openexchange.core.infrastructure.generated.OrderEventsEndDecoder.countEncodingOffset());
        assertEquals(12, com.openexchange.core.infrastructure.generated.OrderEventsEndDecoder.firstAvailableSeqEncodingOffset());
        assertEquals(20, com.openexchange.core.infrastructure.generated.OrderEventsEndDecoder.lastSeqEncodingOffset());
        assertEquals(28, com.openexchange.core.infrastructure.generated.OrderEventsEndDecoder.nextFromSeqEncodingOffset());
        // v9: genesisId appended after the v8 block of 36
        assertEquals(36, com.openexchange.core.infrastructure.generated.OrderEventsEndDecoder.genesisIdEncodingOffset());
        assertEquals(9, com.openexchange.core.infrastructure.generated.OrderEventsEndDecoder.genesisIdSinceVersion());
        // 79
        assertEquals(8, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.requestIdHighEncodingOffset());
        assertEquals(16, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.requestIdLowEncodingOffset());
        assertEquals(24, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.userIdEncodingOffset());
        assertEquals(32, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.expectedLockVersionEncodingOffset());
        assertEquals(36, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.blockWithdrawalsEncodingOffset());
        assertEquals(37, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.blockNewOrdersEncodingOffset());
        assertEquals(38, com.openexchange.core.infrastructure.generated.SetAccountLockDecoder.reasonEncodingOffset());
        // 90
        assertEquals(8, com.openexchange.core.infrastructure.generated.AdminCancelOrderDecoder.userIdEncodingOffset());
        assertEquals(16, com.openexchange.core.infrastructure.generated.AdminCancelOrderDecoder.orderIdEncodingOffset());
        assertEquals(24, com.openexchange.core.infrastructure.generated.AdminCancelOrderDecoder.requestIdHighEncodingOffset());
        assertEquals(32, com.openexchange.core.infrastructure.generated.AdminCancelOrderDecoder.requestIdLowEncodingOffset());
        // 117
        assertEquals(25, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.lockVersionEncodingOffset());
        assertEquals(29, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.withdrawalsBlockedEncodingOffset());
        assertEquals(30, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.newOrdersBlockedEncodingOffset());
        assertEquals(31, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.lockReasonEncodingOffset());
        assertEquals(16, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.knownEncodingOffset());
        assertEquals(17, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.asOfLogPositionEncodingOffset());
        assertEquals(20, com.openexchange.core.infrastructure.generated.UserBalancesDecoder.BalancesDecoder.sbeBlockLength());
        // 118
        assertEquals(8, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.configVersionEncodingOffset());
        assertEquals(12, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.behaviorVersionEncodingOffset());
        assertEquals(16, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.limitsVersionEncodingOffset());
        assertEquals(20, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.orderRequestTtlMsEncodingOffset());
        assertEquals(28, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.moneyRequestTtlMsEncodingOffset());
        assertEquals(36, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.orderEventRingCapacityEncodingOffset());
        assertEquals(40, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxRememberedRequestsEncodingOffset());
        assertEquals(44, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxUsersEncodingOffset());
        assertEquals(48, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxOpenOrdersEncodingOffset());
        assertEquals(52, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.gateStateEncodingOffset());
        assertEquals(53, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.gateReasonsEncodingOffset());
        assertEquals(57, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.asOfLogPositionEncodingOffset());
        // v9: genesisId appended to the root block after asOfLogPosition (v8 block 49, 16 more since v15), before the groups
        assertEquals(65, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.genesisIdEncodingOffset());
        assertEquals(9, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.genesisIdSinceVersion());
        // v10: maxWireVersion appended after genesisId (v9 block 57, 16 more since v15), before the groups
        assertEquals(73, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxWireVersionEncodingOffset());
        assertEquals(2, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxWireVersionEncodingLength());
        assertEquals(12, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxWireVersionId());
        assertEquals(10, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.maxWireVersionSinceVersion());
        assertEquals(103, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.sbeBlockLength());
        assertEquals(60, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.minQuantityEncodingOffset());
        assertEquals(92, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.riskConfigVersionEncodingOffset());
        assertEquals(96, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.gateStateEncodingOffset());
        assertEquals(97, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.gateReasonsEncodingOffset());
        assertEquals(101, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.circuitBreakerEncodingOffset());
        assertEquals(102, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.MarketsDecoder.haltedByEncodingOffset());
        assertEquals(13, com.openexchange.core.infrastructure.generated.CoreConfigReportDecoder.AssetsDecoder.sbeBlockLength());
        assertEquals("118 with five markets and four assets is one small frame", true, HEADER + 75 + 4 + 5 * 103 + 4 + 4 * 13 < 1408);
        // the new ConfigKind value, wire and domain
        assertEquals(4, com.openexchange.core.infrastructure.generated.ConfigKind.LIMITS.value());
        assertEquals(4, com.openexchange.core.domain.ConfigKind.LIMITS.code());
    }

    /** 4.2: the ME feed templates, appended fields after the v6 block (101, 53, 124). */
    @Test
    public void feedIngressTails() {
        assertEquals(109, MeJournalTradeDecoder.BLOCK_LENGTH);
        assertEquals(101, MeJournalTradeDecoder.journalSeqEncodingOffset());
        assertEquals(15, MeJournalTradeDecoder.journalSeqId());
        assertEquals(7, MeJournalTradeDecoder.journalSeqSinceVersion());

        assertEquals(109, MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength());
        assertEquals(101, MeJournalTradeBatchDecoder.TradesDecoder.journalSeqEncodingOffset());
        assertEquals("62 at cap 64 fits the 8192 MTU", 6988, HEADER + 4 + 64 * MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength());

        assertEquals(62, MeJournalTerminalDecoder.BLOCK_LENGTH);
        assertEquals(53, MeJournalTerminalDecoder.journalSeqEncodingOffset());
        assertEquals(9, MeJournalTerminalDecoder.journalSeqId());
        assertEquals(61, MeJournalTerminalDecoder.rejectReasonEncodingOffset());
        assertEquals(10, MeJournalTerminalDecoder.rejectReasonId());
        assertEquals(1, MeJournalTerminalDecoder.rejectReasonEncodingLength());

        assertEquals(153, MeCommandOutcomeDecoder.BLOCK_LENGTH);
        assertEquals(124, MeCommandOutcomeDecoder.journalSeqEncodingOffset());
        assertEquals(132, MeCommandOutcomeDecoder.timeInForceEncodingOffset());
        assertEquals(133, MeCommandOutcomeDecoder.expectedOldRemainingEncodingOffset());
        assertEquals(141, MeCommandOutcomeDecoder.ledgerSizeEncodingOffset());
        assertEquals(145, MeCommandOutcomeDecoder.ledgerCapacityEncodingOffset());
        assertEquals(149, MeCommandOutcomeDecoder.behaviorVersionEncodingOffset());
        assertEquals(4, MeCommandOutcomeDecoder.behaviorVersionEncodingLength());
        assertEquals(22, MeCommandOutcomeDecoder.journalSeqId());
        assertEquals(27, MeCommandOutcomeDecoder.behaviorVersionId());
    }

    /** 4.3 / 4.3a: the new templates 66, 67, 68 and 76. */
    @Test
    public void newTemplates() {
        assertEquals(66, FeedHaltDecoder.TEMPLATE_ID);
        assertEquals(41, FeedHaltDecoder.BLOCK_LENGTH);
        assertEquals(0, FeedHaltDecoder.correlationIdEncodingOffset());
        assertEquals(8, FeedHaltDecoder.reasonEncodingOffset());
        assertEquals(9, FeedHaltDecoder.meEpochSeenEncodingOffset());
        assertEquals(17, FeedHaltDecoder.expectedJournalSeqEncodingOffset());
        assertEquals(25, FeedHaltDecoder.seenJournalSeqEncodingOffset());
        assertEquals(33, FeedHaltDecoder.bridgeIdentityEncodingOffset());

        assertEquals(67, MeCommandReleaseDecoder.TEMPLATE_ID);
        assertEquals(44, MeCommandReleaseDecoder.BLOCK_LENGTH);
        assertEquals(0, MeCommandReleaseDecoder.egressSeqEncodingOffset());
        assertEquals(8, MeCommandReleaseDecoder.journalSeqEncodingOffset());
        assertEquals(16, MeCommandReleaseDecoder.meEpochEncodingOffset());
        assertEquals(24, MeCommandReleaseDecoder.releaseSeqEncodingOffset());
        assertEquals(32, MeCommandReleaseDecoder.ledgerSizeEncodingOffset());
        assertEquals(36, MeCommandReleaseDecoder.ledgerCapacityEncodingOffset());
        assertEquals(40, MeCommandReleaseDecoder.tombstoneRangesEncodingOffset());
        assertEquals(20, MeCommandReleaseDecoder.releasesDecoderId());
        assertEquals(22, MeCommandReleaseDecoder.ReleasesDecoder.sbeBlockLength());
        assertEquals(0, MeCommandReleaseDecoder.ReleasesDecoder.commandIdHighEncodingOffset());
        assertEquals(8, MeCommandReleaseDecoder.ReleasesDecoder.idLowFloorEncodingOffset());
        assertEquals(16, MeCommandReleaseDecoder.ReleasesDecoder.scopeEncodingOffset());
        assertEquals(17, MeCommandReleaseDecoder.ReleasesDecoder.resultEncodingOffset());
        assertEquals(18, MeCommandReleaseDecoder.ReleasesDecoder.removedEncodingOffset());
        assertEquals("frame max at cap 48", 1112, HEADER + MeCommandReleaseDecoder.BLOCK_LENGTH + 4
                + 48 * MeCommandReleaseDecoder.ReleasesDecoder.sbeBlockLength());

        assertEquals(68, MeEngineConfigDecoder.TEMPLATE_ID);
        assertEquals(39, MeEngineConfigDecoder.BLOCK_LENGTH);
        assertEquals(0, MeEngineConfigDecoder.egressSeqEncodingOffset());
        assertEquals(8, MeEngineConfigDecoder.journalSeqEncodingOffset());
        assertEquals(16, MeEngineConfigDecoder.meEpochEncodingOffset());
        assertEquals(24, MeEngineConfigDecoder.configVersionEncodingOffset());
        assertEquals(28, MeEngineConfigDecoder.behaviorVersionEncodingOffset());
        assertEquals(32, MeEngineConfigDecoder.ledgerCapacityEncodingOffset());
        assertEquals(36, MeEngineConfigDecoder.maxWireVersionEncodingOffset());
        assertEquals(2, MeEngineConfigDecoder.maxWireVersionEncodingLength());
        assertEquals(38, MeEngineConfigDecoder.decisionEncodingOffset());

        assertEquals(76, FeedLatchClearDecoder.TEMPLATE_ID);
        assertEquals(17, FeedLatchClearDecoder.BLOCK_LENGTH);
        assertEquals(0, FeedLatchClearDecoder.correlationIdEncodingOffset());
        assertEquals(8, FeedLatchClearDecoder.haltReasonEncodingOffset());
        assertEquals(9, FeedLatchClearDecoder.journalSeqEncodingOffset());
    }

    /** 4.4: egress and admin tails. */
    @Test
    public void egressAndAdminTails() {
        assertEquals(75, FeedPositionReportDecoder.BLOCK_LENGTH);
        assertEquals(25, FeedPositionReportDecoder.meEpochEncodingOffset());
        assertEquals(33, FeedPositionReportDecoder.lastAppliedJournalSeqEncodingOffset());
        assertEquals(41, FeedPositionReportDecoder.feedHaltedEncodingOffset());
        assertEquals(42, FeedPositionReportDecoder.haltReasonEncodingOffset());
        // v15: the duplicates whose content differed, after the v7 tail
        assertEquals(43, FeedPositionReportDecoder.differingDuplicatesEncodingOffset());
        assertEquals(9, FeedPositionReportDecoder.differingDuplicatesId());
        assertEquals(15, FeedPositionReportDecoder.differingDuplicatesSinceVersion());
        assertEquals(51, FeedPositionReportDecoder.lastDifferingDuplicateSeqEncodingOffset());
        assertEquals(10, FeedPositionReportDecoder.lastDifferingDuplicateSeqId());
        assertEquals(15, FeedPositionReportDecoder.lastDifferingDuplicateSeqSinceVersion());
        assertEquals(16, com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder.BLOCK_LENGTH);
        assertEquals(8, com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder.differingDuplicatesSeenEncodingOffset());
        assertEquals(2, com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder.differingDuplicatesSeenId());
        assertEquals(15, com.openexchange.core.infrastructure.generated.QueryFeedPositionDecoder.differingDuplicatesSeenSinceVersion());
        assertEquals(9, com.openexchange.core.infrastructure.generated.SettleRejectReason.LANE_DIFFERS.value());
        assertEquals(59, FeedPositionReportDecoder.lastDifferingDuplicateIdentityEncodingOffset());
        assertEquals(11, FeedPositionReportDecoder.lastDifferingDuplicateIdentityId());
        assertEquals(15, FeedPositionReportDecoder.lastDifferingDuplicateIdentitySinceVersion());
        assertEquals(67, FeedPositionReportDecoder.lastComparableJournalSeqEncodingOffset());
        assertEquals(12, FeedPositionReportDecoder.lastComparableJournalSeqId());
        assertEquals(15, FeedPositionReportDecoder.lastComparableJournalSeqSinceVersion());

        assertEquals(26, CoreConfigDecoder.BLOCK_LENGTH);
        assertEquals(16, CoreConfigDecoder.genesisIdEncodingOffset());
        assertEquals(4, CoreConfigDecoder.genesisIdId());
        // v10: the wire ceiling appended after genesisId
        assertEquals(24, CoreConfigDecoder.maxWireVersionEncodingOffset());
        assertEquals(2, CoreConfigDecoder.maxWireVersionEncodingLength());
        assertEquals(5, CoreConfigDecoder.maxWireVersionId());
        assertEquals(10, CoreConfigDecoder.maxWireVersionSinceVersion());
        assertEquals(26, CoreSbeDemuxerAccess.blockLength(CoreConfigDecoder.TEMPLATE_ID));

        assertEquals(192, OrderEventDecoder.BLOCK_LENGTH);
        assertEquals(166, OrderEventDecoder.meReasonEncodingOffset());
        assertEquals(28, OrderEventDecoder.meReasonId());
        assertEquals(192, OrderEventBatchDecoder.EventsDecoder.sbeBlockLength());
        assertEquals(166, OrderEventBatchDecoder.EventsDecoder.meReasonEncodingOffset());
        assertEquals("103 at cap 42 inside the 8 KiB scratch", 8076, HEADER + 4 + 42 * OrderEventBatchDecoder.EventsDecoder.sbeBlockLength());

        assertEquals(97, MeDispatchDecoder.BLOCK_LENGTH);
        assertEquals(89, MeDispatchDecoder.executeBeforeUsEncodingOffset());
        assertEquals(17, MeDispatchDecoder.executeBeforeUsId());
        assertEquals(14, MeDispatchDecoder.executeBeforeUsSinceVersion());
        assertEquals(80, MeDispatchDecoder.releaseScopeEncodingOffset());
        assertEquals(81, MeDispatchDecoder.expectedOldRemainingEncodingOffset());
        assertEquals(97, MeDispatchBatchDecoder.DispatchesDecoder.sbeBlockLength());
        assertEquals(89, MeDispatchBatchDecoder.DispatchesDecoder.executeBeforeUsEncodingOffset());
        assertEquals(17, MeDispatchBatchDecoder.DispatchesDecoder.executeBeforeUsId());
        assertEquals(80, MeDispatchBatchDecoder.DispatchesDecoder.releaseScopeEncodingOffset());
        assertEquals(81, MeDispatchBatchDecoder.DispatchesDecoder.expectedOldRemainingEncodingOffset());

        assertEquals(28, AdmissionStateDecoder.BLOCK_LENGTH);
        assertEquals(27, AdmissionStateDecoder.haltedByEncodingOffset());
        assertEquals(23, AdmissionStateDecoder.gateReasonsEncodingOffset());
        assertEquals(4, GateReasonsDecoder.ENCODED_LENGTH);
    }

    /** 4.1: wire enum values, and the domain enums carry the same codes (the publisher maps by code). */
    @Test
    public void enumValuesAndDomainCodes() {
        assertEquals(7, SessionClass.REPLICA.value());
        assertEquals(7, com.openexchange.core.infrastructure.generated.GateReason.ME_LEG_LIVE.value());
        assertEquals(8, com.openexchange.core.infrastructure.generated.GateReason.ME_BEHAVIOR.value());
        for (final GateReason g : GateReason.values()) {
            assertEquals(g.name(), g.code(), com.openexchange.core.infrastructure.generated.GateReason.valueOf(g.name()).value());
            assertEquals(g, GateReason.fromCode(g.code()));
        }
        assertEquals(17, GateReason.values().length);
        assertEquals(12, GateReason.BOOK_PENDING.code());
        assertEquals(13, GateReason.NO_MATCHING.code());
        assertEquals(null, GateReason.fromCode(17));
        assertEquals("the set has a bit per reason", 17, java.util.Arrays.stream(GateReasonsDecoder.class.getDeclaredMethods())
                .filter(m -> m.getReturnType() == boolean.class && m.getParameterCount() == 0 && !m.getName().equals("isEmpty"))
                .count());
        assertEquals(50, CoreRejectReason.NO_MATCHING.code());
        assertEquals(49, CoreRejectReason.BOOK_NOT_READY.code());

        assertEquals(40, CoreRejectReason.FEED_HALTED.code());
        assertEquals(41, CoreRejectReason.ME_LANE_INACTIVE.code());
        assertEquals(42, CoreRejectReason.ME_INVALID.code());
        // Equal value by value in both directions: a code only one side has is a code the other side can give away.
        final java.util.Map<String, Integer> wire = new java.util.TreeMap<>();
        for (final com.openexchange.core.infrastructure.generated.CoreRejectReason g
                : com.openexchange.core.infrastructure.generated.CoreRejectReason.values()) {
            if (g != com.openexchange.core.infrastructure.generated.CoreRejectReason.NULL_VAL) {
                wire.put(g.name(), (int) g.value());
            }
        }
        final java.util.Map<String, Integer> domain = new java.util.TreeMap<>();
        for (final CoreRejectReason c : CoreRejectReason.values()) {
            domain.put(c.name(), c.code());
        }
        assertEquals(wire, domain);
        assertEquals("no code twice", domain.size(), new java.util.HashSet<>(domain.values()).size());
        assertEquals(44, CoreRejectReason.DUPLICATE_IDENTITY.code());
        assertEquals(45, CoreRejectReason.HALT_HOLDER_PENDING.code());
        assertEquals(52, CoreRejectReason.EXCHANGE_HELD.code());
        assertEquals(56, CoreRejectReason.MONEY_MOVED.code());
        assertEquals(14, GateReason.EXCHANGE_HELD.code());
        assertEquals(15, GateReason.EXCHANGE_SEALED.code());
        assertEquals(16, GateReason.CANCELS_ONLY.code());
        assertEquals(9, com.openexchange.core.infrastructure.generated.RejectReason.EXCHANGE_HELD.value());
        assertEquals(10, com.openexchange.core.infrastructure.generated.RejectReason.EXCHANGE_SEALED.value());
        for (final com.openexchange.core.domain.ExchangeState s : com.openexchange.core.domain.ExchangeState.values()) {
            assertEquals(s.name(), s.code(), com.openexchange.core.infrastructure.generated.ExchangeState.valueOf(s.name()).value());
        }
        for (final OrderFaultKind k : OrderFaultKind.values()) {
            assertEquals(k.name(), k.code(), com.openexchange.core.infrastructure.generated.OrderFaultKind.valueOf(k.name()).value());
        }
        assertEquals(6, OrderFaultKind.FEED_HALT.code());
        for (final SettleRejectReason r : SettleRejectReason.values()) {
            assertEquals(r.name(), r.ordinal(), com.openexchange.core.infrastructure.generated.SettleRejectReason.valueOf(r.name()).value());
        }
        assertEquals(8, com.openexchange.core.infrastructure.generated.SettleRejectReason.FEED_UNBOUND.value());

        assertEquals(7, FeedHaltReason.values().length);
        for (final FeedHaltReason f : FeedHaltReason.values()) {
            assertEquals(f.name(), f.code(), com.openexchange.core.infrastructure.generated.FeedHaltReason.valueOf(f.name()).value());
        }
        assertEquals(5, FeedHaltReason.SETTLE_REFUSED.code());
        for (final ReleaseScope v : ReleaseScope.values()) {
            assertEquals(v.name(), v.code(), com.openexchange.core.infrastructure.generated.ReleaseScope.valueOf(v.name()).value());
        }
        assertEquals(2, ReleaseScope.values().length);
        for (final ReleaseResult v : ReleaseResult.values()) {
            assertEquals(v.name(), v.code(), com.openexchange.core.infrastructure.generated.ReleaseResult.valueOf(v.name()).value());
        }
        assertEquals(3, ReleaseResult.values().length);
        for (final ConfigDecision v : ConfigDecision.values()) {
            assertEquals(v.name(), v.code(), com.openexchange.core.infrastructure.generated.ConfigDecision.valueOf(v.name()).value());
        }
        assertEquals(4, ConfigDecision.values().length);
        assertEquals(null, ConfigDecision.fromCode(4));

        // GateReasons: one choice per GateReason value, bit = value
        assertTrue(GateReasonsDecoder.admin(1));
        assertTrue(GateReasonsDecoder.applyFault(1 << 6));
        assertTrue(GateReasonsDecoder.meLegLive(1 << 7));
        assertTrue(GateReasonsDecoder.meBehavior(1 << 8));
    }

    /**
     * Version 11: every appended field, its id, offset and sinceVersion, as the schema freezes them. Liquidity sits
     * first in the OrderEvent tail so the three int64 fields after it are 8-byte aligned.
     */
    @Test
    public void v11Fields() {
        final String g = "com.openexchange.core.infrastructure.generated.";
        // {decoder class, field, id, offset, length}
        final Object[][] rows = {
            {"AmendOrderDecoder", "newClientOrderIdHigh", 8, 56, 8}, {"AmendOrderDecoder", "newClientOrderIdLow", 9, 64, 8},
            {"OrderAckDecoder", "filledQty", 13, 74, 8}, {"OrderAckDecoder", "remainingQty", 14, 82, 8},
            {"OrderAckDecoder", "cumQuoteQty", 15, 90, 8},
            {"OrderEventDecoder", "liquidity", 29, 167, 1}, {"OrderEventDecoder", "cumQuoteQty", 30, 168, 8},
            {"OrderEventDecoder", "replaceClientOrderIdHigh", 31, 176, 8},
            {"OrderEventDecoder", "replaceClientOrderIdLow", 32, 184, 8},
            {"OrderEventBatchDecoder$EventsDecoder", "liquidity", 29, 167, 1},
            {"OrderEventBatchDecoder$EventsDecoder", "cumQuoteQty", 30, 168, 8},
            {"OrderEventBatchDecoder$EventsDecoder", "replaceClientOrderIdHigh", 31, 176, 8},
            {"OrderEventBatchDecoder$EventsDecoder", "replaceClientOrderIdLow", 32, 184, 8},
            {"OrderEventsPageDecoder$EventsDecoder", "liquidity", 29, 167, 1},
            {"OrderEventsPageDecoder$EventsDecoder", "cumQuoteQty", 30, 168, 8},
            {"OrderEventsPageDecoder$EventsDecoder", "replaceClientOrderIdHigh", 31, 176, 8},
            {"OrderEventsPageDecoder$EventsDecoder", "replaceClientOrderIdLow", 32, 184, 8},
            {"OrderSnapshotBatchDecoder", "correlationId", 1, 0, 8},
            {"OrderSnapshotBatchDecoder$OrdersDecoder", "cumQuoteQty", 26, 160, 8},
        };
        for (final Object[] r : rows) {
            final String where = r[0] + "." + r[1];
            try {
                final Class<?> c = Class.forName(g + r[0]);
                assertEquals(where + " id", r[2], c.getMethod(r[1] + "Id").invoke(null));
                assertEquals(where + " offset", r[3], c.getMethod(r[1] + "EncodingOffset").invoke(null));
                assertEquals(where + " length", r[4], c.getMethod(r[1] + "EncodingLength").invoke(null));
                assertEquals(where + " sinceVersion", 11, c.getMethod(r[1] + "SinceVersion").invoke(null));
            } catch (final ReflectiveOperationException e) {
                throw new AssertionError(where + ": " + e);
            }
        }
        assertEquals(72, com.openexchange.core.infrastructure.generated.AmendOrderDecoder.BLOCK_LENGTH);
        assertEquals(98, com.openexchange.core.infrastructure.generated.OrderAckDecoder.BLOCK_LENGTH);
        assertEquals(8, com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder.BLOCK_LENGTH);
        assertEquals(168, com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder.OrdersDecoder.sbeBlockLength());
        assertEquals(192, com.openexchange.core.infrastructure.generated.OrderEventsPageDecoder.EventsDecoder.sbeBlockLength());
        // the ingress table follows the header's version: v10 AmendOrder is 56, v11 is 72
        assertEquals(56, CoreSbeDemuxerAccess.blockLength(52, 10));
        assertEquals(72, CoreSbeDemuxerAccess.blockLength(52, 11));
        // Liquidity: the order journal's codes; one new OrderFaultKind value
        assertEquals(0, com.openexchange.core.infrastructure.generated.Liquidity.NONE.value());
        assertEquals(1, com.openexchange.core.infrastructure.generated.Liquidity.TAKER.value());
        assertEquals(2, com.openexchange.core.infrastructure.generated.Liquidity.MAKER.value());
        assertEquals(com.openexchange.core.domain.OrderJournalSink.LIQUIDITY_NONE,
                com.openexchange.core.infrastructure.generated.Liquidity.NONE.value());
        assertEquals(com.openexchange.core.domain.OrderJournalSink.LIQUIDITY_TAKER,
                com.openexchange.core.infrastructure.generated.Liquidity.TAKER.value());
        assertEquals(com.openexchange.core.domain.OrderJournalSink.LIQUIDITY_MAKER,
                com.openexchange.core.infrastructure.generated.Liquidity.MAKER.value());
        assertEquals(9, com.openexchange.core.infrastructure.generated.OrderFaultKind.CUM_QUOTE_OVERFLOW.value());
    }

    /**
     * A v10 frame read by this jar: every v11 field is absent and decodes as its null value, never as a quantity; a
     * reader maps the null to "absent" explicitly.
     */
    @Test
    public void v11FieldsOfAV10FrameAreAbsent() {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[512]);
        b.setMemory(0, b.capacity(), (byte) 0x7F);
        final var e = new com.openexchange.core.infrastructure.generated.OrderEventEncoder().wrapAndApplyHeader(b, 0,
                new MessageHeaderEncoder());
        e.eventSeq(5).meReason((short) 255);
        final var d = new com.openexchange.core.infrastructure.generated.OrderEventDecoder().wrap(b, HEADER, 167, 10);
        assertEquals(5L, d.eventSeq());
        assertEquals(255, d.meReason());
        assertEquals(com.openexchange.core.infrastructure.generated.Liquidity.NULL_VAL, d.liquidity());
        assertEquals(com.openexchange.core.infrastructure.generated.OrderEventDecoder.cumQuoteQtyNullValue(), d.cumQuoteQty());
        assertEquals(Long.MIN_VALUE, d.replaceClientOrderIdHigh());
        final var a = new com.openexchange.core.infrastructure.generated.AmendOrderDecoder().wrap(b, HEADER, 56, 10);
        assertEquals(Long.MIN_VALUE, a.newClientOrderIdHigh());
        assertEquals(Long.MIN_VALUE, a.newClientOrderIdLow());
    }

    /**
     * A v6 to v14 producer's frames are dropped by the jar range (floor 15), counted, never decoded. The engine is past
     * the genesis, so the control deposit under v15 applies and "nothing applied" is the version check's doing.
     */
    @Test
    public void v6ShapedFramesAreSchemaRejects() {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        engine.setEventSink(new com.openexchange.core.determinism.RecordingCoreSink());
        com.openexchange.core.determinism.V3Genesis.boot(engine, 1L);
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
        // {templateId, v6 root block}
        final int[][] v6 = {{61, 101}, {63, 53}, {64, 124}, {70, 16}};
        for (final int[] t : v6) {
            buf.setMemory(0, buf.capacity(), (byte) 0);
            new MessageHeaderEncoder().wrap(buf, 0).blockLength(t[1]).templateId(t[0])
                    .schemaId(MessageHeaderEncoder.SCHEMA_ID).version(6);
            final int len = HEADER + t[1] + (t[0] == 70 ? 8 : 0);
            demuxer.dispatchTrusted(buf, 0, len, 1L);
        }
        final int len = HEADER + new DepositEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                .correlationId(1).userId(1).assetId(0).amount(1).requestIdHigh(0).requestIdLow(0).encodedLength();
        // the same well-formed deposit under every header below the floor
        for (int version = 6; version <= 14; version++) {
            buf.putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
            demuxer.dispatchTrusted(buf, 0, len, 1L);
        }
        assertEquals(4 + 9, demuxer.schemaRejectCount());
        assertEquals(0, demuxer.aboveCeilingDropCount());
        // and under one this build has not heard of: the recorded ceiling 15 decides before the jar range
        buf.putShort(6, (short) 16, ByteOrder.LITTLE_ENDIAN);
        demuxer.dispatchTrusted(buf, 0, len, 1L);
        assertEquals(13, demuxer.schemaRejectCount());
        assertEquals(1, demuxer.aboveCeilingDropCount());
        assertEquals("nothing of a refused frame was applied", 0, engine.accountCount());
        // and under its own version it is applied
        buf.putShort(6, (short) 15, ByteOrder.LITTLE_ENDIAN);
        demuxer.dispatchTrusted(buf, 0, len, 1L);
        assertEquals(13, demuxer.schemaRejectCount());
        assertEquals(1, demuxer.aboveCeilingDropCount());
        assertEquals(1, engine.accountCount());
        assertEquals(1L, engine.account(1).available(0));
        assertEquals(0, demuxer.decodeRejectCount());
    }

    /** The v6 fields of a v7 frame are where a v6 decoder reads them: the prefix bytes equal the v6 layout. */
    @Test
    public void v7FramesKeepTheV6PrefixByteForByte() {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[256]);
        final MeJournalTradeEncoder e = new MeJournalTradeEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                .egressSeq(1).tradeId(2).marketId(3).takerOrderId(4).takerUserId(5).makerOrderId(6).makerUserId(7)
                .price(8).quantity(9).takerIsBuy(BoolFlag.TRUE).meTimestampUs(10).takerOmsOrderId(11).makerOmsOrderId(12)
                .meEpoch(13).journalSeq(14);
        assertEquals(109, e.encodedLength());
        // the v6 layout (block 101): meEpoch was the last field at 93
        assertEquals(93, MeJournalTradeDecoder.meEpochEncodingOffset());
        assertEquals(13L, buf.getLong(HEADER + 93, ByteOrder.LITTLE_ENDIAN));
        assertEquals(14L, buf.getLong(HEADER + 101, ByteOrder.LITTLE_ENDIAN));
        final MeJournalTradeDecoder d = new MeJournalTradeDecoder().wrapAndApplyHeader(buf, 0, new MessageHeaderDecoder());
        assertEquals(2L, d.tradeId());
        assertEquals(12L, d.makerOmsOrderId());
        assertEquals(13L, d.meEpoch());
        assertEquals(14L, d.journalSeq());
        // the other appended templates: the last v6 field keeps its v6 offset (taken from the a9a865d codecs) and the
        // first v7 field starts at the v6 block length
        final int[][] lastV6AndFirstV7 = {
            // {last v6 field offset (v6), its v7 offset, v6 block, first v7 field offset}
            {116, MeCommandOutcomeDecoder.meEpochEncodingOffset(), 124, MeCommandOutcomeDecoder.journalSeqEncodingOffset()},
            {45, MeJournalTerminalDecoder.meEpochEncodingOffset(), 53, MeJournalTerminalDecoder.journalSeqEncodingOffset()},
            {24, FeedPositionReportDecoder.journalEnabledEncodingOffset(), 25, FeedPositionReportDecoder.meEpochEncodingOffset()},
            {15, AdmissionStateDecoder.logPositionEncodingOffset(), 23, AdmissionStateDecoder.gateReasonsEncodingOffset()},
            {158, OrderEventDecoder.updatedAtUsEncodingOffset(), 166, OrderEventDecoder.meReasonEncodingOffset()},
            {79, MeDispatchDecoder.timeInForceEncodingOffset(), 80, MeDispatchDecoder.releaseScopeEncodingOffset()},
            {12, CoreConfigDecoder.behaviorVersionEncodingOffset(), 16, CoreConfigDecoder.genesisIdEncodingOffset()},
        };
        for (final int[] row : lastV6AndFirstV7) {
            assertEquals("v6 prefix unchanged", row[0], row[1]);
            assertEquals("v7 appended after the v6 block", row[2], row[3]);
        }
    }
}
