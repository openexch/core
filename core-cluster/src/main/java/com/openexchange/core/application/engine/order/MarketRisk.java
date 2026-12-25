// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.domain.HaltedBy;

/**
 * Per-market replicated state (risk spec B3; layout section 4): the full RiskConfigSet record with its
 * version, the circuit breaker with who tripped it, the collar reference (last applied trade) and the top of book from
 * the last applied MarketTick (worst price of a market order, market-buy budget; triggers) and what stops wait for after a reopening. Genesis = today's boot defaults for
 * each recorded market with the collar and slippage in basis points.
 */
public final class MarketRisk {

    /** The highest basis-point value of the collar and the market-buy slippage: 100%. */
    public static final int MAX_BPS = 10_000;

    /** Section 4 record: 14 longs, 5 ints, 2 bytes, then the outside price. */
    public static final int SNAPSHOT_BYTES = 8 * 14 + 4 * 5 + 2 + ReferencePrice.SNAPSHOT_BYTES;

    /** {@link #stopsWaitTradeId} of a market that never worked: its first opening is no reopening. */
    public static final long NEVER_WORKED = -1L;

    public final int marketId;
    public long configVersion;
    public long minQuantity = 1L;
    public long maxQuantity = Long.MAX_VALUE;
    public long minNotional = 0L;
    public long maxNotional = Long.MAX_VALUE;
    public long maxPositionPerMarket = Long.MAX_VALUE;
    public int priceCollarBps = 2_000;
    public int maxOrdersPerSec = 100;
    public int maxOrdersPerMin = 1_000;
    public int maxOpenOrders = 500;
    /** Width of a market order's worst price around the quote, both sides, and of the estimate of a buy without a budget. */
    public int marketBuySlippageBps = 500;
    /** Who tripped the circuit breaker, {@link HaltedBy#NONE} while it is not tripped. */
    public HaltedBy haltedBy = HaltedBy.NONE;
    /** The market reopened and nothing traded since: no stop fires and no trailing extreme moves. */
    public boolean stopsWait;
    /**
     * While {@link #stopsWait}: {@link #lastTradeId} at the reopening; a tick with a later trade ends the wait. Else 0, or
     * {@link #NEVER_WORKED} before the market's first opening.
     */
    public long stopsWaitTradeId = NEVER_WORKED;
    public long lastTradePrice;
    public long lastTradeId;
    /** Log time at which {@link #lastTradePrice} was set. */
    public long lastTradeTime;
    public long bestBid;
    public long bestAsk;
    public long bookVersion;
    public long lastTickTs;
    /** The outside price of this market; it decides nothing. */
    public final ReferencePrice reference = new ReferencePrice();

    public MarketRisk(final int marketId) {
        this.marketId = marketId;
    }

    public boolean breakerTripped() {
        return haltedBy != HaltedBy.NONE;
    }

    /** Is {@code candidate} a structurally valid full record (risk spec B3 validation table)? */
    public static boolean valid(final long minQuantity, final long maxQuantity, final long minNotional, final long maxNotional,
                                final int priceCollarBps, final int maxOrdersPerSec, final int maxOrdersPerMin,
                                final int maxOpenOrders, final long maxPositionPerMarket, final int marketBuySlippageBps) {
        return minQuantity >= 1 && maxQuantity >= 1 && minQuantity <= maxQuantity
                && minNotional >= 0 && maxNotional >= 0 && minNotional <= maxNotional
                && priceCollarBps >= 0 && priceCollarBps <= MAX_BPS && maxOrdersPerSec >= 1 && maxOrdersPerMin >= maxOrdersPerSec
                && maxOpenOrders >= 1 && maxPositionPerMarket >= 1
                && marketBuySlippageBps >= 0 && marketBuySlippageBps <= MAX_BPS;
    }

    public boolean sameConfig(final long minQuantity, final long maxQuantity, final long minNotional, final long maxNotional,
                              final int priceCollarBps, final int maxOrdersPerSec, final int maxOrdersPerMin,
                              final int maxOpenOrders, final long maxPositionPerMarket, final int marketBuySlippageBps) {
        return this.minQuantity == minQuantity && this.maxQuantity == maxQuantity && this.minNotional == minNotional
                && this.maxNotional == maxNotional && this.priceCollarBps == priceCollarBps
                && this.maxOrdersPerSec == maxOrdersPerSec && this.maxOrdersPerMin == maxOrdersPerMin
                && this.maxOpenOrders == maxOpenOrders && this.maxPositionPerMarket == maxPositionPerMarket
                && this.marketBuySlippageBps == marketBuySlippageBps;
    }

    public void applyConfig(final long configVersion, final long minQuantity, final long maxQuantity, final long minNotional,
                            final long maxNotional, final int priceCollarBps, final int maxOrdersPerSec, final int maxOrdersPerMin,
                            final int maxOpenOrders, final long maxPositionPerMarket, final int marketBuySlippageBps) {
        this.configVersion = configVersion;
        this.minQuantity = minQuantity;
        this.maxQuantity = maxQuantity;
        this.minNotional = minNotional;
        this.maxNotional = maxNotional;
        this.priceCollarBps = priceCollarBps;
        this.maxOrdersPerSec = maxOrdersPerSec;
        this.maxOrdersPerMin = maxOrdersPerMin;
        this.maxOpenOrders = maxOpenOrders;
        this.maxPositionPerMarket = maxPositionPerMarket;
        this.marketBuySlippageBps = marketBuySlippageBps;
    }
}
