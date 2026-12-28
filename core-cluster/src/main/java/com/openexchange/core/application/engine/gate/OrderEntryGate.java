// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.gate;

import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.Market;

/**
 * The replicated order-entry gate (K5 item 3, hardening B4): one global switch (marketId 0) and one per
 * market. While a gate is SUSPENDED, order admission (CreateOrder, AmendOrder) is refused GATE_CLOSED and
 * stops and iceberg refills wait for the reopening; cancels, deposits, withdrawals, settlements, queries and
 * timers keep flowing. The three reasons of the start check are answered by name instead of GATE_CLOSED, hold
 * withdrawals too, and are set and cleared by the engine only (an ADMIN OPEN is refused while one is set). NO_MATCHING
 * is the engine's too and answered by name when it is alone, but it holds no withdrawals and halts the markets. The two
 * of a held and a sealed exchange stop cancels and deposits too ({@code HoldRules}). Genesis state is SUSPENDED/GENESIS for the global gate: a fresh cluster admits no orders until
 * an ADMIN opens it, so the cutover checklist has a hard step instead of a hope. Rules may close a gate
 * (retention budget, bridge halt, ME capacity); only an ADMIN opens one. Snapshotted (layout v4 section 5).
 *
 * <p><b>The reason set.</b> {@code reasons} is the authority: {@link #addReason} and {@link #clearReason} touch one
 * bit, and state and reason are derived ({@code reasons == 0 -> OPEN/ADMIN}, else SUSPENDED with the lowest set bit), so
 * one cause can never overwrite or clear another.</p>
 */
public final class OrderEntryGate {

    public static final int GLOBAL = 0;
    public static final int MARKETS = Market.MAX_ID; // before a catalog is recorded
    private static final int CAPACITY = CoreConfigStateMachine.MAX_MARKETS + 1;
    /** The bit of every GateReason; any other one is refused on restore. */
    private static final int KNOWN_BITS = knownBits();
    /** The reasons a start check sets; they end with the check and are no halt of a market. */
    private static final int CHECK_BITS = 1 << GateReason.START_CHECK.code() | 1 << GateReason.MATCH_BEHIND.code();
    /** The reasons only the global gate can have. */
    private static final int GLOBAL_ONLY = CHECK_BITS | 1 << GateReason.CORE_BEHIND.code()
            | 1 << GateReason.NO_MATCHING.code()
            | 1 << GateReason.EXCHANGE_HELD.code() | 1 << GateReason.EXCHANGE_SEALED.code()
            | 1 << GateReason.CANCELS_ONLY.code();
    /** The reason only a market gate can have. */
    private static final int MARKET_ONLY = 1 << GateReason.BOOK_PENDING.code();

    private final GateState[] state = new GateState[CAPACITY];
    private final GateReason[] reason = new GateReason[CAPACITY];
    private final int[] reasons = new int[CAPACITY];

    private final CoreConfigStateMachine config;

    public OrderEntryGate() {
        this(new CoreConfigStateMachine());
    }

    public OrderEntryGate(final CoreConfigStateMachine config) {
        this.config = config;
        reset();
    }

    /** Genesis: global SUSPENDED/GENESIS, every market OPEN/ADMIN. */
    public void reset() {
        for (int m = 0; m < CAPACITY; m++) {
            state[m] = GateState.OPEN;
            reason[m] = GateReason.ADMIN;
            reasons[m] = 0;
        }
        state[GLOBAL] = GateState.SUSPENDED;
        reason[GLOBAL] = GateReason.GENESIS;
        reasons[GLOBAL] = 1 << GateReason.GENESIS.code();
    }

    public boolean validMarket(final int marketId) {
        return marketId >= 0 && marketId < config.marketSlots();
    }

    /** Does order entry for {@code marketId} pass? Requires the global gate AND the market gate OPEN. */
    public boolean admits(final int marketId) {
        if (!validMarket(marketId) || marketId == GLOBAL) {
            return false;
        }
        return state[GLOBAL] == GateState.OPEN && state[marketId] == GateState.OPEN;
    }

    /**
     * {@link #admits}, but blind to a running start check: whether the market is halted. A start check only delays
     * order entry, so it is no halt that stops have to wait out for a trade.
     */
    public boolean admitsAfterCheck(final int marketId) {
        return validMarket(marketId) && marketId != GLOBAL && (reasons[GLOBAL] & ~CHECK_BITS) == 0
                && reasons[marketId] == 0;
    }

    public boolean has(final int marketId, final GateReason r) {
        return (reasons[marketId] & (1 << r.code())) != 0;
    }

    /** Whether {@code r} is the one reason that closes this gate. */
    public boolean hasOnly(final int marketId, final GateReason r) {
        return reasons[marketId] == 1 << r.code();
    }

    /** {@code reasons |= bit}. @return true when the bit was new */
    public boolean addReason(final int marketId, final GateReason r) {
        final int bit = 1 << r.code();
        if ((reasons[marketId] & bit) != 0) {
            return false;
        }
        setReasons(marketId, reasons[marketId] | bit);
        return true;
    }

    /** {@code reasons &= ~bit} (only that bit). @return true when it was set */
    public boolean clearReason(final int marketId, final GateReason r) {
        final int bit = 1 << r.code();
        if ((reasons[marketId] & bit) == 0) {
            return false;
        }
        setReasons(marketId, reasons[marketId] & ~bit);
        return true;
    }

    /** ADMIN OPEN, every bit cleared. @return true when anything was set */
    public boolean clearAll(final int marketId) {
        if (reasons[marketId] == 0) {
            return false;
        }
        setReasons(marketId, 0);
        return true;
    }

    /** Install a bitmask and derive state and reason from it (6.1). */
    public void setReasons(final int marketId, final int bits) {
        reasons[marketId] = bits;
        state[marketId] = bits == 0 ? GateState.OPEN : GateState.SUSPENDED;
        reason[marketId] = bits == 0 ? GateReason.ADMIN : GateReason.fromCode(Integer.numberOfTrailingZeros(bits));
    }

    /** 6.2 bit ownership: ADMIN 0, RETENTION_BUDGET 1, RECOVERY 3, APPLY_FAULT 6 are ADMIN's; the rest are engine-owned.
     * CANCELS_ONLY 16 is set by an ADMIN too, but only at one moment ({@code CoreEngine.applyOrderEntryGate}). */
    public static boolean adminOwned(final GateReason r) {
        return r == GateReason.ADMIN || r == GateReason.RETENTION_BUDGET || r == GateReason.RECOVERY || r == GateReason.APPLY_FAULT;
    }

    /** Restore only (section 5 layout v2); {@link #restoreBreach} validates it. */
    public void restore(final int marketId, final GateState s, final GateReason r, final int bits) {
        state[marketId] = s;
        reason[marketId] = r;
        reasons[marketId] = bits;
    }

    /** 6.3 restore validation for one market, or null. */
    public String restoreBreach(final int marketId) {
        final int bits = reasons[marketId];
        if ((bits & ~KNOWN_BITS) != 0) {
            return "gate " + marketId + " reasons 0x" + Integer.toHexString(bits) + " has a bit of no reason";
        }
        if (marketId != GLOBAL && (bits & GLOBAL_ONLY) != 0) {
            return "gate " + marketId + " reasons 0x" + Integer.toHexString(bits) + " has a bit of the global gate";
        }
        if (marketId == GLOBAL && (bits & MARKET_ONLY) != 0) {
            return "gate " + marketId + " reasons 0x" + Integer.toHexString(bits) + " has a bit of a market gate";
        }
        final GateState s = bits == 0 ? GateState.OPEN : GateState.SUSPENDED;
        final GateReason r = bits == 0 ? GateReason.ADMIN : GateReason.fromCode(Integer.numberOfTrailingZeros(bits));
        return s == state[marketId] && r == reason[marketId] ? null
                : "gate " + marketId + " " + state[marketId] + "/" + reason[marketId] + " is not derived from reasons 0x"
                        + Integer.toHexString(bits);
    }

    private static int knownBits() {
        int bits = 0;
        for (final GateReason r : GateReason.values()) {
            bits |= 1 << r.code();
        }
        return bits;
    }

    public GateState state(final int marketId) {
        return state[marketId];
    }

    public GateReason reason(final int marketId) {
        return reason[marketId];
    }

    public int reasons(final int marketId) {
        return reasons[marketId];
    }
}
