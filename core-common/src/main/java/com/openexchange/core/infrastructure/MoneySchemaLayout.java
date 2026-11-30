// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

/**
 * The money schema's block lengths per version: what a frame of each template carries at a given header version.
 * Money-schema evolution is append-only, so the root of a template at version {@code v} is its fields whose
 * {@code sinceVersion} is at most {@code v}, laid out from offset 0, and a group entry likewise. A reader that checks
 * a frame against the generated {@code BLOCK_LENGTH} of its own jar refuses every valid frame of an earlier version
 * once the template grows; a reader that checks against this table accepts exactly the frames of the header's
 * version.
 *
 * <p>Each table is a run of {@code sinceVersion, length} pairs in ascending version: the length applies from that
 * version on, up to the next pair. A version below the first pair is a template the schema did not define yet.
 * {@code MoneySchemaLayoutTest} compares every entry with the schema XML and with the generated
 * {@code *SinceVersion()}, {@code *EncodingOffset()} and {@code *EncodingLength()} constants, so a schema change that
 * is not mirrored here fails the build.</p>
 *
 * <p>Allocation-free: a lookup is a switch and a scan of a few constants, safe on the ingress path.</p>
 */
public final class MoneySchemaLayout {

    private static final int[] ROOT_1 = {0, 28, 6, 44}; // Deposit
    private static final int[] ROOT_2 = {0, 28, 6, 44}; // Withdraw
    private static final int[] ROOT_3 = {0, 37}; // Hold
    private static final int[] ROOT_4 = {0, 24}; // Release
    private static final int[] ROOT_5 = {0, 69}; // Settle
    private static final int[] ROOT_6 = {0, 32}; // TerminalRelease
    private static final int[] ROOT_7 = {0, 8}; // QueryFeedPosition
    private static final int[] ROOT_8 = {0, 8}; // RequestBalanceSnapshot
    private static final int[] ROOT_9 = {0, 8}; // RequestHoldSnapshot
    private static final int[] ROOT_10 = {0, 36}; // HoldAck
    private static final int[] ROOT_11 = {0, 37}; // HoldReject
    private static final int[] ROOT_12 = {0, 28}; // BalanceUpdate
    private static final int[] ROOT_13 = {0, 24}; // SettlementApplied
    private static final int[] ROOT_14 = {0, 29, 6, 30}; // WithdrawReject
    private static final int[] ROOT_15 = {0, 36, 6, 37}; // DepositAck
    private static final int[] ROOT_16 = {0, 36, 6, 37}; // WithdrawAck
    private static final int[] ROOT_17 = {0, 24, 4, 25, 7, 43}; // FeedPositionReport
    private static final int[] ROOT_18 = {0, 12}; // BalanceSnapshotEnd
    private static final int[] ROOT_19 = {0, 28}; // HoldSnapshotEntry
    private static final int[] ROOT_20 = {0, 12}; // HoldSnapshotEnd
    private static final int[] ROOT_21 = {0, 44}; // SettleFault
    private static final int[] ROOT_22 = {5, 0}; // BalanceUpdateBatch
    private static final int[] ENTRY_22_10 = {5, 28}; // BalanceUpdateBatch.updates
    private static final int[] ROOT_23 = {5, 0}; // HoldAckBatch
    private static final int[] ENTRY_23_10 = {5, 36}; // HoldAckBatch.acks
    private static final int[] ROOT_24 = {5, 0}; // SettlementAppliedBatch
    private static final int[] ENTRY_24_10 = {5, 24}; // SettlementAppliedBatch.settlements
    private static final int[] ROOT_25 = {5, 0}; // HoldSnapshotBatch
    private static final int[] ENTRY_25_10 = {5, 28}; // HoldSnapshotBatch.holds
    private static final int[] ROOT_30 = {0, 16}; // InitTradeHighWater
    private static final int[] ROOT_31 = {3, 12}; // Subscribe
    private static final int[] ROOT_32 = {4, 9}; // SetMoneyJournal
    private static final int[] ROOT_33 = {5, 0}; // SettleBatch
    private static final int[] ENTRY_33_10 = {5, 69}; // SettleBatch.settles
    private static final int[] ROOT_50 = {6, 115}; // CreateOrder
    private static final int[] ROOT_51 = {6, 56}; // CancelOrder
    private static final int[] ROOT_52 = {6, 56, 11, 72}; // AmendOrder
    private static final int[] ROOT_53 = {6, 24}; // RequestOrderSnapshot
    private static final int[] ROOT_54 = {8, 20}; // RequestOrderEvents
    private static final int[] ROOT_55 = {8, 16}; // RequestUserBalances
    private static final int[] ROOT_56 = {8, 8}; // RequestCoreConfig
    private static final int[] ROOT_60 = {6, 52}; // MarketTick
    private static final int[] ROOT_61 = {6, 101, 7, 109}; // MeJournalTrade
    private static final int[] ROOT_62 = {6, 0}; // MeJournalTradeBatch
    private static final int[] ENTRY_62_20 = {6, 101, 7, 109}; // MeJournalTradeBatch.trades
    private static final int[] ROOT_63 = {6, 53, 7, 62}; // MeJournalTerminal
    private static final int[] ROOT_64 = {6, 124, 7, 153}; // MeCommandOutcome
    private static final int[] ROOT_65 = {6, 20}; // RequestPendingDispatch
    private static final int[] ROOT_66 = {7, 41}; // FeedHalt
    private static final int[] ROOT_67 = {7, 44}; // MeCommandRelease
    private static final int[] ENTRY_67_20 = {7, 22}; // MeCommandRelease.releases
    private static final int[] ROOT_68 = {7, 39}; // MeEngineConfig
    private static final int[] ROOT_70 = {6, 16, 7, 24, 10, 26}; // CoreConfig
    private static final int[] ENTRY_70_10 = {6, 60}; // CoreConfig.markets
    private static final int[] ENTRY_70_11 = {6, 13}; // CoreConfig.assets
    private static final int[] ROOT_71 = {6, 76}; // RiskConfigSet
    private static final int[] ROOT_72 = {6, 14}; // CircuitBreaker
    private static final int[] ROOT_73 = {6, 14}; // OrderEntryGate
    private static final int[] ROOT_74 = {6, 16}; // QuarantineOrder
    private static final int[] ROOT_75 = {6, 12}; // RequestRiskConfig
    private static final int[] ROOT_76 = {7, 17}; // FeedLatchClear
    private static final int[] ROOT_77 = {8, 28}; // CoreLimitsSet
    private static final int[] ROOT_80 = {6, 31}; // RegisterSession
    private static final int[] ROOT_100 = {6, 74, 11, 98}; // OrderAck
    private static final int[] ROOT_101 = {6, 64}; // OrderReject
    private static final int[] ROOT_102 = {6, 166, 7, 167, 11, 192}; // OrderEvent
    private static final int[] ROOT_103 = {6, 0}; // OrderEventBatch
    private static final int[] ENTRY_103_20 = {6, 166, 7, 167, 11, 192}; // OrderEventBatch.events
    private static final int[] ROOT_104 = {6, 80, 7, 89}; // MeDispatch
    private static final int[] ROOT_105 = {6, 0}; // MeDispatchBatch
    private static final int[] ENTRY_105_20 = {6, 80, 7, 89}; // MeDispatchBatch.dispatches
    private static final int[] ROOT_106 = {6, 0, 11, 8}; // OrderSnapshotBatch
    private static final int[] ENTRY_106_20 = {6, 160, 11, 168}; // OrderSnapshotBatch.orders
    private static final int[] ROOT_107 = {6, 28}; // OrderSnapshotEnd
    private static final int[] ROOT_108 = {6, 20}; // PendingDispatchEnd
    private static final int[] ROOT_109 = {6, 23, 7, 27}; // AdmissionState
    private static final int[] ROOT_110 = {6, 16}; // AdminAck
    private static final int[] ROOT_111 = {6, 45}; // DepositReject
    private static final int[] ROOT_112 = {6, 17}; // ConfigApplied
    private static final int[] ROOT_113 = {6, 45}; // OrderFault
    private static final int[] ROOT_114 = {6, 29}; // SettleRejected
    private static final int[] ROOT_115 = {8, 8}; // OrderEventsPage
    private static final int[] ENTRY_115_20 = {8, 167, 11, 192}; // OrderEventsPage.events
    private static final int[] ROOT_116 = {8, 36, 9, 44}; // OrderEventsEnd
    private static final int[] ROOT_117 = {8, 25}; // UserBalances
    private static final int[] ENTRY_117_20 = {8, 20}; // UserBalances.balances
    private static final int[] ROOT_118 = {8, 49, 9, 57, 10, 59}; // CoreConfigReport
    private static final int[] ENTRY_118_20 = {8, 102}; // CoreConfigReport.markets
    private static final int[] ENTRY_118_21 = {8, 13}; // CoreConfigReport.assets

    private MoneySchemaLayout() {
    }

    /**
     * The root block length of {@code templateId} at header version {@code version}: the end offset of the last root
     * field with {@code sinceVersion <= version}. -1 when the template is unknown or newer than {@code version}.
     */
    public static int blockLength(final int templateId, final int version) {
        return at(root(templateId), version);
    }

    /**
     * The entry block length of group {@code groupId} of {@code templateId} at header version {@code version}. -1
     * when the template or the group is unknown, or newer than {@code version}.
     */
    public static int entryLength(final int templateId, final int groupId, final int version) {
        if (templateId < 0 || templateId > 0xFFFF || groupId < 0 || groupId > 0xFF) {
            return -1;
        }
        return at(entry((templateId << 8) | groupId), version);
    }

    private static int at(final int[] steps, final int version) {
        if (steps == null || version < steps[0]) {
            return -1;
        }
        int length = steps[1];
        for (int i = 2; i < steps.length && steps[i] <= version; i += 2) {
            length = steps[i + 1];
        }
        return length;
    }

    private static int[] root(final int templateId) {
        switch (templateId) {
            case 1: return ROOT_1;
            case 2: return ROOT_2;
            case 3: return ROOT_3;
            case 4: return ROOT_4;
            case 5: return ROOT_5;
            case 6: return ROOT_6;
            case 7: return ROOT_7;
            case 8: return ROOT_8;
            case 9: return ROOT_9;
            case 10: return ROOT_10;
            case 11: return ROOT_11;
            case 12: return ROOT_12;
            case 13: return ROOT_13;
            case 14: return ROOT_14;
            case 15: return ROOT_15;
            case 16: return ROOT_16;
            case 17: return ROOT_17;
            case 18: return ROOT_18;
            case 19: return ROOT_19;
            case 20: return ROOT_20;
            case 21: return ROOT_21;
            case 22: return ROOT_22;
            case 23: return ROOT_23;
            case 24: return ROOT_24;
            case 25: return ROOT_25;
            case 30: return ROOT_30;
            case 31: return ROOT_31;
            case 32: return ROOT_32;
            case 33: return ROOT_33;
            case 50: return ROOT_50;
            case 51: return ROOT_51;
            case 52: return ROOT_52;
            case 53: return ROOT_53;
            case 54: return ROOT_54;
            case 55: return ROOT_55;
            case 56: return ROOT_56;
            case 60: return ROOT_60;
            case 61: return ROOT_61;
            case 62: return ROOT_62;
            case 63: return ROOT_63;
            case 64: return ROOT_64;
            case 65: return ROOT_65;
            case 66: return ROOT_66;
            case 67: return ROOT_67;
            case 68: return ROOT_68;
            case 70: return ROOT_70;
            case 71: return ROOT_71;
            case 72: return ROOT_72;
            case 73: return ROOT_73;
            case 74: return ROOT_74;
            case 75: return ROOT_75;
            case 76: return ROOT_76;
            case 77: return ROOT_77;
            case 80: return ROOT_80;
            case 100: return ROOT_100;
            case 101: return ROOT_101;
            case 102: return ROOT_102;
            case 103: return ROOT_103;
            case 104: return ROOT_104;
            case 105: return ROOT_105;
            case 106: return ROOT_106;
            case 107: return ROOT_107;
            case 108: return ROOT_108;
            case 109: return ROOT_109;
            case 110: return ROOT_110;
            case 111: return ROOT_111;
            case 112: return ROOT_112;
            case 113: return ROOT_113;
            case 114: return ROOT_114;
            case 115: return ROOT_115;
            case 116: return ROOT_116;
            case 117: return ROOT_117;
            case 118: return ROOT_118;
            default: return null;
        }
    }

    /** Keyed {@code templateId << 8 | groupId}. */
    private static int[] entry(final int key) {
        switch (key) {
            case (22 << 8) | 10: return ENTRY_22_10;
            case (23 << 8) | 10: return ENTRY_23_10;
            case (24 << 8) | 10: return ENTRY_24_10;
            case (25 << 8) | 10: return ENTRY_25_10;
            case (33 << 8) | 10: return ENTRY_33_10;
            case (62 << 8) | 20: return ENTRY_62_20;
            case (67 << 8) | 20: return ENTRY_67_20;
            case (70 << 8) | 10: return ENTRY_70_10;
            case (70 << 8) | 11: return ENTRY_70_11;
            case (103 << 8) | 20: return ENTRY_103_20;
            case (105 << 8) | 20: return ENTRY_105_20;
            case (106 << 8) | 20: return ENTRY_106_20;
            case (115 << 8) | 20: return ENTRY_115_20;
            case (117 << 8) | 20: return ENTRY_117_20;
            case (118 << 8) | 20: return ENTRY_118_20;
            case (118 << 8) | 21: return ENTRY_118_21;
            default: return null;
        }
    }
}
