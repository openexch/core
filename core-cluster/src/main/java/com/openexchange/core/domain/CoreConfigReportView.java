// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain;

/**
 * Read-only view of what a config report carries: the recorded config, the limits record, the global gate, and per
 * market the recorded row, the client-facing risk limits and the market's own gate and breaker state. Markets and
 * assets are indexed {@code 0..count-1} in ascending id; both counts are 0 while no config is recorded.
 */
public interface CoreConfigReportView {

    long configVersion();

    long behaviorVersion();

    long limitsVersion();

    long requestTtlMs();

    int requestPerUserCap();

    int orderEventRingCapacity();

    /** The recorded CoreConfig's genesis id, 0 while no CoreConfig is recorded. */
    long genesisId();

    /** The recorded CoreConfig's wire ceiling, 0 while no CoreConfig is recorded. Never this jar's own version. */
    long maxWireVersion();

    /** The global gate: wire state code and reason bitmask. */
    int gateStateCode();

    int gateReasons();

    /** The replicated money-journal switch (SetMoneyJournal). */
    boolean moneyJournalEnabled();

    /** The ME binding the feed recorded (FRESH, then BUMPs); boundMeEpoch 0 while unbound. */
    long boundMeEpoch();

    long meConfigVersion();

    long meBehaviorVersion();

    long meLedgerCapacity();

    int meMaxWireVersion();

    /** Routed feed bindings for config-status.json. Source rows are ordered by ascending target epoch. */
    record Source(long meEpoch, long boundMeEpoch, long meConfigVersion, long meBehaviorVersion, long meLedgerCapacity,
                  int meMaxWireVersion) { }

    default int sourceCount() { return 0; }

    default Source source(int index) { throw new IndexOutOfBoundsException(index); }

    int marketCount();

    int marketId(int index);

    String symbol(int index);

    int baseAssetId(int index);

    int quoteAssetId(int index);

    long tickSize(int index);

    long minPrice(int index);

    long maxPrice(int index);

    long lotSize(int index);

    default long meEpoch(int index) { return 0L; }

    long minQuantity(int index);

    long maxQuantity(int index);

    long minNotional(int index);

    long maxNotional(int index);

    long riskConfigVersion(int index);

    // The rest of the market's replicated RiskConfigSet record (not on the RequestCoreConfig reply; config-status.json)

    int priceCollarBps(int index);

    int maxOrdersPerSec(int index);

    int maxOrdersPerMin(int index);

    int maxOpenOrders(int index);

    long maxPositionPerMarket(int index);

    int marketBuySlippageBps(int index);

    int marketGateStateCode(int index);

    int marketGateReasons(int index);

    boolean circuitBreaker(int index);

    int assetCount();

    int assetId(int index);

    String assetCode(int index);

    int assetScale(int index);
}
